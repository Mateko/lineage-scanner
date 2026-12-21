"""Entitix import file: the scan as the data model, processes and data flows that Entitix imports.

Entitix (https://entitix.tech) imports a JSON document of rows by data type on the *Import* page of an
organization, format *JSON*. It matches what it already holds by name and skips it, so importing a later scan adds
only what is new. The scan becomes:

* a system and a data model named after the scanned project (``systems``, ``projects``);
* an entity per dataset (``entities``), typed by its kind and named as its system names it, as Entitix's own
  data models do: a table by its SQL name, a file by its path, a topic or a queue by its name, market data by its
  vendor and instrument, an object or a database by its URI. An API is an entity per resource: the endpoints of
  ``/users/...`` are the ``users API``, those under the scope of another resource
  (``/shops/{shopId}/orders/...``) the API of their own resource (``orders API``); the relative URLs
  of the code base and the URLs of a local server are its own APIs, the others are named with their host
  (``positions API · positions.quant.internal``). Where datasets of two systems would have one name, the system
  follows it (``orders · warehouse``). The URI, or the paths of the endpoints, are in the description. A data store
  per namespace (``data_sources``);
* its attributes (``columns``), in the order a schema declares them, with their types, nullability, keys and
  descriptions: the columns of a table (DDL, dbt, ORM models, warehouse catalog, infrastructure), the fields of a
  message (AsyncAPI), and of an API the fields its endpoints return and are sent (OpenAPI, the models and the
  returned dictionaries of the code) or, where nothing says, the parameters of its calls - never its paths. The
  other columns its column lineage names follow. Entitix draws lineage between columns, so a dataset whose flows or
  uses are known only as a whole and that declares no column gets the column :data:`WHOLE`;
* processes (``processes``), named for what they do and their project (Entitix finds the process of a mapping by its
  name in the whole organization, so the processes of two code bases stay apart). Where the code base serves an API,
  a process per resource - ``Manage orders · <project>``, or ``View orders`` where requests change nothing -, its
  steps the requests that exchange data with the tables, named after their handlers (``create_order``: *Create
  order*). A workflow (an Airflow DAG, a Dagster or Prefect workflow, a Step Functions state machine) is a process of
  its tasks in dependency order; any other module that moves data one named after its file, its steps the functions
  (*Load prices*) and the module code (named after the file). Where a step is in the code is in its metadata;
* what each step does with columns (``mappings``), with the operation it does: ``READ``, ``WRITE`` (Entitix's
  *Create*), ``UPDATE`` or ``DELETE`` - by the HTTP method of a request (``GET``, ``POST``, ``PUT`` / ``PATCH``,
  ``DELETE``) and the statement of SQL (``INSERT``, ``UPDATE`` / ``MERGE``, ``DELETE`` / ``TRUNCATE``). A
  ``READ`` of a source column into its target column, a ``READ`` without a target for a column a filter, join or
  grouping reads, the columns a statement selects, filters by, inserts or sets. A use of a whole dataset is a use of
  each column it declares (a ``DELETE``: of its primary key, the rows), of :data:`WHOLE` where it declares none.
  Entitix counts the target column of a mapping as written.

A process says what it does, not all its code touches (:func:`_activity`): a request the attributes it stores, else
those it returns, and the rows it deletes - not the permissions it checks nor the log it keeps. Left out with the
surroundings are the clients of the API the code base serves, the modules that only lend functions to its handlers,
database migrations and seeds.

Entitix keeps one mapping of a step, a column and a usage, and skips the others of an import. So that no flow is
lost, a read without a target is left out where the step also maps the column to a target, and a column a step
maps to several target columns is mapped, for each of them, by a step of its own named ``<step> → <target>``.

Entitix documents what the code base does: the evidence of its tests (pytest, Jest, Playwright and the like) is
left out, and so are datasets no evidence is sure of (a string that only looks like a path), dynamic datasets
(named only at runtime, a URL whose path is only placeholders), hosts reserved for examples (``.invalid``,
``example.com``) and references (grants, links).
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import reduce
from graphlib import CycleError, TopologicalSorter
from pathlib import PurePosixPath
from typing import Any, Final

from lineage_scanner.analysis.code.alembic import TITLE as MIGRATIONS
from lineage_scanner.analysis.code.model import MODULE_SCOPE
from lineage_scanner.analysis.code.modules import module_name
from lineage_scanner.discovery.files import is_migration_path, is_sample_path, is_test_path
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import (
    COLUMNS_ATTRIBUTE,
    CONDITION_ATTRIBUTE,
    PARAMETERS_ATTRIBUTE,
    SERVER_ROLE,
    SUMMARY_ATTRIBUTE,
    Access,
    AccessMode,
    Confidence,
    Dataset,
    DatasetKind,
    DatasetSchema,
    Flow,
    Job,
    SchemaField,
    SourceLocation,
)
from lineage_scanner.domain.naming import split_url
from lineage_scanner.exporters.areas import Material, divided, folders
from lineage_scanner.exporters.base import ExportContext, Exporter, inventory
from lineage_scanner.naming import ACRONYMS, singular, words

WHOLE: Final = "*"
"""The column that stands for a whole dataset that declares no column."""
WHOLE_TYPE: Final = "ALL"
"""Data type of :data:`WHOLE`: all the columns of the dataset."""
UNKNOWN_TYPE: Final = "UNKNOWN"
"""Data type of a column no schema types (Entitix requires one)."""
SURE: Final = Confidence.MEDIUM
"""The confidence of the evidence an entity needs."""
_MAX_NAME: Final = 255  # Entitix names are VARCHAR(255)
_MAX_DATA_TYPE: Final = 100  # and data types VARCHAR(100)
_ENTITY_TYPES: Final = {
    DatasetKind.TABLE: "TABLE",
    DatasetKind.FILE: "FILE",
    DatasetKind.OBJECT_STORE: "FILE",
    DatasetKind.API: "REST_API",
    DatasetKind.STREAM: "KAFKA_TOPIC",
    DatasetKind.QUEUE: "MESSAGE_QUEUE",
    DatasetKind.MARKET_DATA: "DATASET",
}
_SOURCE_TYPES: Final = {
    DatasetKind.TABLE: "DATABASE",
    DatasetKind.DATABASE: "DATABASE",
    DatasetKind.FILE: "FILE_SYSTEM",
    DatasetKind.OBJECT_STORE: "FILE_SYSTEM",
    DatasetKind.API: "API_GATEWAY",
    DatasetKind.STREAM: "KAFKA_CLUSTER",
    DatasetKind.QUEUE: "MQ_BROKER",
}
_PLACEHOLDERS: Final = re.compile(r"\$?\{[^{}]*\}")
_WEB_FILES: Final = (
    ".html", ".htm", ".css", ".scss", ".js", ".mjs", ".cjs", ".jsx", ".ts", ".tsx", ".map", ".png", ".jpg",
    ".jpeg", ".gif", ".svg", ".ico", ".webp", ".avif", ".woff", ".woff2", ".ttf", ".eot", ".webmanifest",
)  # fmt: skip
_WEB_NAMES: Final = frozenset({"robots.txt", "sitemap.xml", "llms.txt", "humans.txt", "ads.txt", "security.txt"})
"""Files of a web site: its pages, scripts, styles, images and fonts, and what it tells crawlers."""
_USAGES: Final = {(True, False): "READ", (False, True): "WRITE", (True, True): "UPDATE"}
_HTTP_USAGES: Final = {
    "GET": "READ", "HEAD": "READ", "OPTIONS": "READ", "POST": "WRITE", "PUT": "UPDATE", "PATCH": "UPDATE",
    "DELETE": "DELETE",
}  # fmt: skip
_STATEMENT_USAGES: Final = {"UPDATE": "UPDATE", "MERGE": "UPDATE", "DELETE": "DELETE", "TRUNCATE": "DELETE"}
"""What a statement that writes does to its target (any other write creates rows)."""

# APIs: their resources
_API_MOUNTS: Final = frozenset({"api", "rest"})
_ACTIONS: Final = frozenset({
    "add", "remove", "delete", "create", "edit", "update", "set", "get", "list", "test", "verify", "pause", "resume",
    "enable", "disable", "toggle", "transfer", "copy", "move", "archive", "unarchive", "restore", "cancel", "approve",
    "reject", "publish", "unpublish", "subscribe", "unsubscribe", "invite", "accept", "decline", "join", "leave",
    "start", "stop", "sync", "refresh", "import", "export", "upload", "download", "send", "mark", "reset", "confirm",
    "close", "reopen", "lock", "unlock", "assign", "unassign", "link", "unlink", "bulk", "clone", "duplicate", "save",
    "apply", "search", "preview", "run", "retry", "rename", "merge", "reorder", "clear", "count", "unsub",
})  # fmt: skip
"""Verbs a segment of a path starts with where it names what is done to an item."""
"""Leading segments of a path under which a server mounts its API."""
_VERSION: Final = re.compile(r"v\d+(?:\.\d+)*", re.IGNORECASE)
_PARAMETER: Final = re.compile(r"\$?\{[^{}]*\}|:\w+|<[^<>]*>")
_QUERY_KEYS: Final = re.compile(r"(?:^|&)([A-Za-z_][\w.-]*)=")
_LOCAL_HOSTS: Final = frozenset({"localhost", "127.0.0.1", "0.0.0.0", "::1"})  # noqa: S104 - a name, not a bind
_EXAMPLE_HOSTS: Final = re.compile(r"(?:^|\.)(?:example\.(?:com|org|net)|[^.]+\.(?:invalid|example|test))$")
"""Hosts RFC 2606 and RFC 6761 reserve for examples and tests: no system holds data there."""

# Processes: their names
_GENERIC_STEMS: Final = frozenset({
    "index", "main", "app", "client", "init", "__init__", "__main__", "utils", "util", "helpers", "common",
    "config", "settings", "core", "base", "api", "service", "services", "handler", "handlers", "routes", "router",
    "views", "models", "lib", "run", "script", "cli", "server", "worker", "build", "mod", "module",
})  # fmt: skip
"""File names that do not say what a module does without their directory (``api/client.ts``)."""
_STRUCTURAL_DIRS: Final = frozenset({"src", "lib", "app", "apps", "source", "sources", "code", "pkg", "internal"})
_WORDS: Final = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+|\d+")

type Row = dict[str, Any]


class EntitixExporter(Exporter):
    name = "entitix"
    extension = "entitix.json"
    description = "Entitix import file: data model, processes and column-level data flows (Import, JSON)"
    imports_into_entitix = True

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        return json.dumps(entitix_document(graph, context), indent=2, ensure_ascii=False) + "\n"


@dataclass(frozen=True, slots=True)
class _Step:
    process: str
    name: str
    order: int
    job: Job
    scope: str = ""
    """The function of a module the step is (``""``: a task of a workflow, all its code)."""
    operation: _Operation | None = None
    """What the step does with an API of the code base."""


@dataclass(frozen=True, slots=True, order=True)
class _Mapping:
    process: str
    step: str
    usage: str
    source: str
    source_column: str
    target: str = ""
    target_column: str = ""
    part: str = ""
    """The target that names the step of its own the mapping goes to (``""``: the step itself)."""

    @property
    def use(self) -> tuple[str, str, str, str, str]:
        """What Entitix holds once: a usage of a column by a step."""
        return self.process, self.step, self.usage, self.source, self.source_column

    @property
    def target_label(self) -> str:
        return self.target if self.target_column == WHOLE else f"{self.target}.{self.target_column}"

    def row(self) -> Row:
        return {
            "process_name": self.process, "step_name": _part_name(self.step, self.part), "usage_type": self.usage,
            "source_schema": "", "source_table": self.source, "source_column": self.source_column,
            "target_schema": "", "target_table": self.target, "target_column": self.target_column,
        }  # fmt: skip


def entitix_document(graph: LineageGraph, context: ExportContext) -> dict[str, list[Row]]:
    """The rows Entitix imports, by data type (in the order Entitix resolves them)."""
    project = _name(context.project or "lineage-scanner")
    described = f"found by lineage-scanner {context.version}"
    graph = _documented(graph)
    documented = sorted((d for d in graph.datasets.values() if not d.is_dynamic), key=lambda d: d.id)
    datasets = [d for d in documented if d.kind is not DatasetKind.DATABASE]  # a database: the source of its tables
    served = {a.dataset.id: a.job.id for a in graph.accesses if _is_served(a)}
    apis = _Apis((d for d in datasets if d.kind is DatasetKind.API), served)
    names = _entity_names(datasets, project, apis)
    attributes = _Attributes(graph, names, apis)
    handlers = _Handlers(graph.accesses, names)
    active = _activity(graph, handlers, apis)
    scopes = _Scopes(active.accesses, active.flows)
    using = {a.job.id for a in active.accesses if a.mode is not AccessMode.REFERENCE and a.dataset.id in names}
    using.update(f.job.id for f in active.flows if f.source.id in names and f.target.id in names)
    workflows = {(j.namespace, j.parent) for j in active.jobs.values() if j.parent}
    steps = _Steps((j for j in active.jobs.values() if j.id in using or (j.namespace, j.parent or j.name) in workflows),
                   scopes, handlers)  # fmt: skip
    model = _Model(names, attributes, scopes, steps)
    mappings = _one_target_per_use(model.mappings(active))
    used: dict[str, set[str]] = defaultdict(set)  # by entity: the columns the mappings name
    for mapping in mappings:
        used[mapping.source].add(mapping.source_column)
        if mapping.target:
            used[mapping.target].add(mapping.target_column)

    members: dict[str, list[Dataset]] = defaultdict(list)  # by entity: its datasets
    for dataset in datasets:
        name = names[dataset.id]
        if dataset.kind is not DatasetKind.API or attributes.schema(name) is not None or used[name]:
            members[name].append(dataset)  # an API nothing is known of is no entity
    areas = divided(_material(graph, members, steps, mappings), project, context.areas)
    models = {area: index for index, area in enumerate(areas.names or [project], start=1)}
    entities: list[Row] = []
    column_rows: list[Row] = []
    rows = {row.dataset.id: row for row in inventory(graph)}
    for entity_id, (name, group) in enumerate(sorted(members.items()), start=1):
        found = rows.get(group[0].id)
        where = f" at {found.first_location}" if found is not None and found.first_location else ""
        entities.append({
            "id": entity_id, "name": name, "entity_type": _entity_type(group[0]),
            "description": f"{_what(group, apis)}, {described}{where}", "project_id": models[areas.entities[name]],
            "project_ids": [models[area] for area in areas.shown_in(name)],
        })  # fmt: skip
        column_rows.extend(_columns(entity_id, name, attributes.schema(name), used[name], described))
    of_system = {area: context.areas.system_of(area) or project for area in models}
    systems = {name: index for index, name in enumerate(dict.fromkeys([project, *sorted(of_system.values())]), start=1)}
    scanned = f"Code base scanned by lineage-scanner {context.version}"
    return {
        "systems": [
            {"id": index, "name": name, "description": scanned if name == project else f"System of {project}"}
            for name, index in systems.items()
            if name in of_system.values()
        ],
        "projects": [
            {
                "id": index,
                "name": area,
                "system_id": systems[of_system[area]],
                "description": f"Data flows {described}" if area == project else f"An area of {project}, {described}",
            }
            for area, index in models.items()
        ],
        "entities": entities,
        "columns": [{"id": index, **row} for index, row in enumerate(column_rows, start=1)],
        "processes": _processes(steps, mappings, described, {p: models[a] for p, a in areas.processes.items()}),
        "mappings": [mapping.row() for mapping in mappings],
        "data_sources": _data_sources(documented, described),
    }


def proposed_areas(document: Mapping[str, Sequence[Row]]) -> dict[str, list[str]]:
    """The entities of each data model of an :func:`entitix_document`, for a plan of people to start from."""
    models = {row["id"]: row["name"] for row in document["projects"]}
    found: dict[str, list[str]] = {name: [] for name in sorted(models.values())}
    for row in document["entities"]:
        found[models[row["project_id"]]].append(row["name"])
    return {name: entities for name, entities in found.items() if entities}


def _material(
    graph: LineageGraph, members: Mapping[str, list[Dataset]], steps: _Steps, mappings: Iterable[_Mapping]
) -> Material:
    """What links the entities, for :func:`~lineage_scanner.exporters.areas.divided`."""
    found = Material(members.keys())
    for mapping in mappings:
        found.uses[mapping.process, mapping.source] += 1
        if mapping.target:
            found.uses[mapping.process, mapping.target] += 1
            found.flows.add((mapping.source, mapping.target))
            found.changes.add((mapping.process, mapping.target))
        elif mapping.usage != "READ":
            found.changes.add((mapping.process, mapping.source))
    apis: dict[str, str] = {}
    titles: dict[str, str] = {}
    active = {process for process, _ in found.uses}
    for step in steps:
        if step.process in active:
            titles.setdefault(step.process, step.process.rpartition(" · ")[0] or step.process)
            if step.operation is not None:
                apis[step.process] = step.operation.api
                titles[step.process] = _title([step.operation.api.partition(" API")[0]])
                found.changes.add((step.process, step.operation.api))
    tables = {d.name.lower(): name for name, group in members.items() for d in group if d.kind is DatasetKind.TABLE}
    modules: dict[str, str] = {}
    for name, group in members.items():
        schema = next((s for d in group if d.kind is DatasetKind.TABLE and (s := graph.schemas.get(d.id))), None)
        if schema is None:
            continue
        if not is_migration_path(schema.source):
            modules[name] = schema.source
        for column in schema.fields:
            referred = column.references.lower()
            target = tables.get(referred) or tables.get(referred.rpartition(".")[0])
            if target and target != name:
                found.references.add((name, target))
    entity = {d.id: name for name, group in members.items() for d in group}
    served = {a.dataset.id for a in graph.accesses if _is_served(a)}
    for access in graph.accesses:
        key, path = access.dataset.id, access.location.path
        if key in entity and (key not in served or _is_served(access)):
            changes = access.mode is not AccessMode.READ and not is_migration_path(path)
            votes = 3 if changes or key in served else 1
            for folder in folders(path):
                found.folders[entity[key], folder] += votes
    for name, module in modules.items():
        for folder in folders(module):
            found.folders[name, folder] += 5
    return replace(found, modules=modules, titles=titles, apis=apis)


def _documented(graph: LineageGraph) -> LineageGraph:
    """What Entitix documents: the evidence outside the tests, of the data some of it is sure of.

    Data is what the code base uses (reads, writes, calls) or a schema declares - not what it only mentions (a
    URL, a path in a script) -, named as more than a placeholder (not ``{table}``), and no file of a web site (a
    page, a script, a style, an image, a font) nor an endpoint of no resource or of a host for examples.
    """
    production = graph.restricted(
        (a for a in graph.accesses if not _is_sample(a.location.path)),
        (f for f in graph.flows if not _is_sample(f.location.path)),
    )
    used = {a.dataset.id for a in production.accesses if a.mode is not AccessMode.REFERENCE or _is_served(a)}
    used.update(d.id for f in production.flows for d in (f.source, f.target))
    sure = {
        key
        for key, dataset in production.filtered(SURE).datasets.items()
        if _is_data(dataset) and (key in used or key in production.schemas)
    }
    return production.restricted(
        (a for a in production.accesses if a.dataset.id in sure),
        (f for f in production.flows if f.source.id in sure and f.target.id in sure),
    )


def _activity(graph: LineageGraph, handlers: _Handlers, apis: _Apis) -> LineageGraph:
    """What the processes of a code base do, without what is around it.

    Migrations change the schema, once: they are no process. Where the code base serves an API, its operations are the
    processes. What a handler exchanges between its endpoint and the tables is what it does: the attributes it stores,
    or else those it returns. The checks, logs and notifications around that are left out, and so is what modules
    lend to others (:func:`_lending`), and the clients that call the API.
    """
    migrations = {j.id for j in graph.jobs.values() if j.title == MIGRATIONS}
    skipped = {j.id for j in graph.jobs.values() if j.id in migrations or f"{j.namespace}::{j.parent}" in migrations}
    skipped.update({a.job.id for a in graph.accesses if is_migration_path(a.location.path)})
    skipped.update({f.job.id for f in graph.flows if is_migration_path(f.location.path)})
    lent = _lending(graph, handlers.jobs)
    kept = {j.id for j in graph.jobs.values() if j.parent or j.entry_point or j.id in handlers.jobs}

    def own(job: str, scope: str) -> bool:  # done by the job, not by those it lends a function to
        return job in kept or (job, scope) not in lent

    accesses = [
        a
        for a in graph.accesses
        if a.job.id not in skipped
        and own(a.job.id, a.attributes.get("scope", ""))
        and (handlers.essential(a) if a.job.id in handlers.jobs else not (handlers and apis.is_own(a.dataset)))
    ]
    changing = {(f.job.id, f.scope) for f in graph.flows if f.columns and f.source.kind is DatasetKind.API}
    flows = [
        f
        for f in graph.flows
        if f.job.id not in skipped
        and own(f.job.id, f.scope)
        and (
            handlers.exchanges(f) and (f.source.kind is DatasetKind.API or (f.job.id, f.scope) not in changing)
            if f.job.id in handlers.jobs
            else not (handlers and (apis.is_own(f.source) or apis.is_own(f.target)))
        )
    ]
    return replace(graph, accesses=accesses, flows=flows)


@dataclass(frozen=True, slots=True)
class _Lent:
    """What modules lend to others: what it does is done by its callers (ADR-63)."""

    modules: frozenset[str]
    """The jobs of the modules the handlers reach - services, repositories, models -, through the classes they create
    too: what they do is part of the requests."""
    functions: Mapping[str, frozenset[str]]
    """By job, the functions and methods of its module other modules call, tests aside (``CronRepository.sync``), as
    ``LineageGraph.calls`` lists them: what they do is part of what their callers do."""

    def __contains__(self, use: tuple[str, str]) -> bool:
        job, scope = use
        return job in self.modules or scope in self.functions.get(job, ())


def _lending(graph: LineageGraph, handlers: Iterable[str]) -> _Lent:
    """What the Python modules lend to the handlers and to each other. A class created by a module that is no handler
    may yet be run by a framework (a mutation of GraphQL, a task of a queue), as may a module no one calls: they do
    what they do by themselves, but for the functions others call, whose work the linker carries into the callers."""
    jobs = {module_name(j.source_path): j.id for j in graph.jobs.values() if j.language == "python" and not j.parent}

    def of(name: str) -> tuple[str, str]:  # the job of the module a name is of (the longest), and the name in it
        module = name.rpartition(".")[0]
        while module and module not in jobs:
            module = module.rpartition(".")[0]
        return (jobs[module], name.removeprefix(f"{module}.")) if module else ("", "")

    functions: dict[str, set[str]] = defaultdict(set)
    for caller, called in graph.calls.items():
        if not is_test_path(graph.jobs[caller].source_path):
            for job, function in map(of, called):
                if job and job != caller:
                    functions[job].add(function)
    pending = list(handlers)
    reached = set(pending)
    while pending:
        for job, _ in map(of, graph.uses.get(pending.pop(), ())):
            if job and job not in reached:
                reached.add(job)
                pending.append(job)
    return _Lent(frozenset(reached), {job: frozenset(scopes) for job, scopes in functions.items()})


class _Handlers:
    """The functions that handle the requests of the code base's API."""

    def __init__(self, accesses: Sequence[Access], names: Mapping[str, str]) -> None:
        self.operations: dict[tuple[str, str], _Operation] = {}
        for access in accesses:
            if _is_served(access) and access.dataset.id in names:
                key = (access.job.id, access.attributes.get("scope", MODULE_SCOPE))
                operation = self.operations.get(key)
                method = access.attributes.get("http_method", "").upper()
                if operation is None:
                    summary = access.attributes.get(SUMMARY_ATTRIBUTE, "")
                    self.operations[key] = _Operation(names[access.dataset.id], (method,), access, summary)
                else:
                    self.operations[key] = replace(operation, methods=(*operation.methods, method))
        self.jobs = {job for job, _ in self.operations}
        self._names = names

    def __bool__(self) -> bool:
        return bool(self.operations)

    def changes(self, api: str) -> bool:
        """Some request to the API changes data."""
        return any(set(o.methods) - {"GET", "HEAD"} for o in self.operations.values() if o.api == api)

    def exchanges(self, flow: Flow) -> bool:
        """A flow of attributes between an endpoint and a table."""
        return bool(flow.columns) and (flow.job.id, flow.scope) in self.operations

    def essential(self, access: Access) -> bool:
        """A use of data a handler is for, besides what it exchanges: the rows it deletes."""
        operation = self.operations.get((access.job.id, access.attributes.get("scope", MODULE_SCOPE)))
        return operation is not None and "DELETE" in operation.methods and _statement(access) == "DELETE"


@dataclass(frozen=True, slots=True)
class _Operation:
    api: str
    """The entity of its endpoint."""
    methods: tuple[str, ...]
    access: Access
    summary: str = ""

    @property
    def usage(self) -> str:
        """What it does with what it exchanges."""
        changing = [m for m in self.methods if m not in ("GET", "HEAD")]
        return _HTTP_USAGES.get(changing[0] if changing else "GET", "READ")


def _statement(access: Access) -> str:
    return access.attributes.get("statement", "").upper()


def _is_served(access: Access) -> bool:
    """The code base handles the requests of the endpoint."""
    return access.attributes.get("role") == SERVER_ROLE


def _is_sample(path: str) -> bool:
    """Code of the tests, demos, fixtures or mocks of the code base."""
    return is_test_path(path) or is_sample_path(path)


def _is_data(dataset: Dataset) -> bool:
    if _PLACEHOLDERS.search(dataset.name):
        named = _PLACEHOLDERS.sub("", dataset.name)
        if dataset.kind in (DatasetKind.FILE, DatasetKind.OBJECT_STORE):
            named = re.sub(r"(?:\.\w{1,8})+$", "", named)  # {file}.json.gz: a file named at runtime
        if not named.strip("./_-: "):
            return False  # named only by a placeholder: {table}
    if dataset.kind is DatasetKind.API:
        return _Endpoint.of(dataset) is not None
    if dataset.kind not in (DatasetKind.FILE, DatasetKind.OBJECT_STORE):
        return True
    path = dataset.name.lower().rstrip("/")
    web = path.endswith(_WEB_FILES) or PurePosixPath(path).name in _WEB_NAMES
    code = dataset.namespace == "file" and (path.startswith("src/") or not PurePosixPath(path).suffix)
    return not web and not code and not is_sample_path(path)  # nor fixtures, mocks, demos


# ------------------------------------------------------------------------------------------------- APIs
@dataclass(frozen=True, slots=True)
class _Endpoint:
    """An endpoint as its API holds it: on a host (``""``: of the code base itself), by the segments of its path."""

    host: str
    segments: tuple[str, ...]

    @classmethod
    def of(cls, dataset: Dataset) -> _Endpoint | None:
        """The endpoint a call names, or ``None`` where its path names no resource or its host is for examples.

        The base URL a placeholder stands for (``${BASE}/api/x``) and the mount of the code base's own API
        (``/api``) are no part of the path; a placeholder that ends a segment (``/branches${query}``) is its query.
        """
        host = "" if dataset.namespace == "endpoint" else _system(dataset.namespace)
        hostname = (split_url(dataset.namespace).hostname or "") if host else ""
        if hostname in _LOCAL_HOSTS:
            host = ""  # a server running locally: the code base's own
        elif hostname and _EXAMPLE_HOSTS.search(hostname):
            return None
        path = dataset.name.strip().split("#", 1)[0].split("?", 1)[0]
        segments = [s for s in path.split("/") if s]
        while segments and not _PARAMETER.sub("", segments[0]).strip():
            segments.pop(0)  # the base URL
        if segments:
            last = segments[-1]
            stripped = re.sub(r"(?<=[\w-])\$?\{[^{}]*\}$", "", last)
            segments[-1] = stripped or last
        if not host and segments and _PARAMETER.sub("", segments[0]).lower() in _API_MOUNTS:
            segments.pop(0)
        endpoint = cls(host, tuple(segments))
        return endpoint if endpoint.routed else None

    @property
    def path(self) -> str:
        return "/" + "/".join(self.segments)

    @property
    def routed(self) -> bool:
        """Some segment of the path names something: it is no URL built at runtime."""
        return any(_is_static(s) and s.lower() not in _API_MOUNTS for s in self.segments)

    @property
    def route(self) -> tuple[str, ...]:
        """The segments after the mount and the version of the API (``/api/v2``)."""
        start = 0
        while start < len(self.segments) and (
            self.segments[start].lower() in _API_MOUNTS or _VERSION.fullmatch(self.segments[start])
        ):
            start += 1
        return self.segments[start:]

    @property
    def arguments(self) -> tuple[str, ...]:
        """The parameters of the path, by name."""
        return tuple(dict.fromkeys(a for s in self.segments if not _is_static(s) and (a := _argument(s))))

    def resource(self, nested: frozenset[str]) -> str:
        """The resource the endpoint belongs to: its first segment, or the one it nests (``nested``) in a scope."""
        route = self.route
        if len(route) >= 3 and _is_static(route[0]) and not _is_static(route[1]) and route[2] in nested:
            return route[2]
        return next((s for s in route if _is_static(s)), "")

    def nests(self) -> str:
        """The resource under the scope of another (``/shops/{id}/<resource>/...``) where the path goes on
        below it, else ``""``: ``verify`` of ``integrations/{id}/verify/{token}`` and ``add_github`` of
        ``projects/{id}/add_github/save`` are what is done to the item, ``export`` of
        ``teams/{id}/export/templates`` a part of the API."""
        route = self.route
        scoped = len(route) >= 4 and _is_static(route[0]) and not _is_static(route[1]) and _is_static(route[2])
        rows = _is_static(route[3]) and not _is_action(route[3]) if scoped else False
        return route[2] if scoped and (rows or not _is_action(route[2])) else ""


def _argument(segment: str) -> str:
    """The name of a parameter in a path: ``{user_id}``, ``${user.id}``, ``:id``, ``<int:id>``."""
    parts = re.findall(r"[A-Za-z_]\w*", segment.rpartition(":")[2] if segment.startswith("<") else segment)
    return "_".join(parts[-2:] if len(parts) > 1 and len(parts[-1]) < 3 else parts[-1:])


def _is_static(segment: str) -> bool:
    return bool(segment) and not _PARAMETER.fullmatch(segment)


def _is_collection(segment: str) -> bool:
    """A segment that names rows (``orders``, ``issue_comments``), not what is done to one (``remove``,
    ``add_members``) nor a part of it (``name``)."""
    named = words(segment)
    return bool(named) and not _is_action(segment) and singular(named[-1]) != named[-1]


def _is_action(segment: str) -> bool:
    """A segment that says what is done (``verify``, ``add_slack``)."""
    return next(iter(words(segment)), "") in _ACTIONS


class _Apis:
    """The endpoints of the APIs a scan calls, and the resource each belongs to.

    A segment that follows the scope of another resource (``shops/{shopId}/orders``) is a resource of
    its own where some endpoint goes on below it (``.../orders/{id}``); where none does, it is an action or a
    part of the scope's resource (``notifications/{id}/read``) - unless another module than the resource's serves it,
    and it names rows or that module serves nothing else (``teams/{id}/dashboard``). What is done to an
    item (``checks/{code}/remove``, ``projects/{code}/add_slack``) stays with the item whichever module serves it, and
    so does a part of it (``checks/{code}/name``) that a module of many pages serves.

    A call of an endpoint the code base serves is a call of that endpoint, as its route names it: the web client's
    ``/users/{userId}`` is the ``/users/{user_id}`` of the server.
    """

    def __init__(self, datasets: Iterable[Dataset], served: Mapping[str, str] | None = None) -> None:
        served = served or {}  # by the module that handles it
        self.endpoints: dict[str, _Endpoint] = {}
        for dataset in datasets:
            endpoint = _Endpoint.of(dataset)
            if endpoint is not None:
                self.endpoints[dataset.id] = endpoint
        routes = _Routes(self.endpoints[key] for key in sorted(served) if key in self.endpoints)
        self.endpoints = {
            key: endpoint if key in served else routes.serving(endpoint) or endpoint
            for key, endpoint in self.endpoints.items()
        }
        nested: dict[str, set[str]] = defaultdict(set)
        for endpoint in self.endpoints.values():
            if endpoint.nests():
                nested[endpoint.host].add(endpoint.nests())
        at = {self.endpoints[key]: module for key, module in served.items() if key in self.endpoints}
        scopes: dict[tuple[str, str], set[str]] = defaultdict(set)  # the modules that serve a resource itself
        for endpoint, module in at.items():
            if len(endpoint.route) < 3:
                scopes[(endpoint.host, endpoint.route[0])].add(module)
        areas: dict[str, set[tuple[str, ...]]] = defaultdict(set)  # what each module serves: its part of the API
        for endpoint, module in at.items():
            scoped = len(endpoint.route) >= 3 and not _is_static(endpoint.route[1])
            areas[module].add((endpoint.host, *endpoint.route[: 3 if scoped else 1]))
        for endpoint, module in at.items():
            route = endpoint.route
            if len(route) == 3 and not _is_static(route[1]) and _is_static(route[2]) and not _is_action(route[2]):
                owners = scopes.get((endpoint.host, route[0]), {module})
                if module not in owners and (_is_collection(route[2]) or len(areas[module]) == 1):
                    nested[endpoint.host].add(route[2])
        self._nested = {host: frozenset(resources) for host, resources in nested.items()}

    def endpoint(self, dataset: Dataset) -> _Endpoint:
        return self.endpoints.get(dataset.id) or _Endpoint("", (dataset.name,))

    def is_own(self, dataset: Dataset) -> bool:
        """An endpoint of the code base itself, not of another system."""
        return dataset.kind is DatasetKind.API and not self.endpoint(dataset).host

    def label(self, dataset: Dataset, project: str) -> str:
        """The API of an endpoint: ``<resource> API``, with its host where it is not the code base's own."""
        endpoint = self.endpoint(dataset)
        resource = endpoint.resource(self._nested.get(endpoint.host, frozenset()))
        if not endpoint.host:
            return f"{resource} API" if resource else f"{project} API"
        return f"{resource} API · {endpoint.host}" if resource else endpoint.host


class _Routes:
    """The endpoints a code base serves, found by the path of a call."""

    def __init__(self, endpoints: Iterable[_Endpoint]) -> None:
        self._by_length: dict[tuple[str, int], list[_Endpoint]] = defaultdict(list)
        for endpoint in dict.fromkeys(endpoints):
            self._by_length[(endpoint.host, len(endpoint.segments))].append(endpoint)

    def serving(self, call: _Endpoint) -> _Endpoint | None:
        """The route a call reaches: every segment the same, or a parameter of the route; the most literal one."""
        reached = [
            route
            for route in self._by_length.get((call.host, len(call.segments)), ())
            if all(r == c or not _is_static(r) for r, c in zip(route.segments, call.segments, strict=True))
        ]
        return max(reached, key=lambda r: (sum(map(_is_static, r.segments)), r.path), default=None)


def _what(group: list[Dataset], apis: _Apis) -> str:
    """The datasets of an entity: their URI, or the API and how many endpoints of it the code base uses."""
    first = group[0]
    if first.kind is not DatasetKind.API:
        return ", ".join(d.id for d in group)
    paths = sorted({apis.endpoint(d).path for d in group})
    host = apis.endpoint(first).host
    where = f"at {host}" if host else "of the code base"
    return f"The API {where}, endpoint{'s' if len(paths) > 1 else ''} {', '.join(paths)}"


# ---------------------------------------------------------------------------------------------- columns
class _Attributes:
    """The columns of the entities: the fields a schema declares for their datasets.

    The attributes of an API are those of its endpoints: what they return and are sent. Where no code and no
    specification says, they are the arguments of its calls (``/prices/{symbol}?day=``: ``symbol``, ``day``).
    """

    def __init__(self, graph: LineageGraph, names: Mapping[str, str], apis: _Apis) -> None:
        self._names = names
        self._own: dict[str, tuple[SchemaField, ...]] = {}  # by dataset
        declared: dict[str, list[DatasetSchema]] = defaultdict(list)
        arguments: dict[str, list[DatasetSchema]] = defaultdict(list)
        asked: dict[str, dict[str, None]] = defaultdict(dict)
        for access in graph.accesses:
            if access.dataset.kind is DatasetKind.API:
                query = _QUERY_KEYS.findall(access.dataset.name.partition("?")[2])
                asked[access.dataset.id].update(dict.fromkeys([*_listed(access, PARAMETERS_ATTRIBUTE), *query]))
        for key, name in names.items():
            schema, dataset = _keyed(graph.schemas.get(key)), graph.datasets[key]
            if schema is not None and schema.fields:
                declared[name].append(schema)
            elif dataset.kind is DatasetKind.API:
                given = {**dict.fromkeys(apis.endpoint(dataset).arguments), **asked[key]}
                if given:
                    arguments[name].append(DatasetSchema(dataset, tuple(SchemaField(a) for a in given)))
        self._schemas = {name: reduce(DatasetSchema.merged, group) for name, group in {**arguments, **declared}.items()}
        for key, name in names.items():
            schema = _keyed(graph.schemas.get(key))
            if schema is not None and schema.fields:
                self._own[key] = schema.fields
            elif name in self._schemas and graph.datasets[key].kind is not DatasetKind.API:
                self._own[key] = self._schemas[name].fields
            elif name not in declared:
                self._own[key] = next((x.fields for x in arguments.get(name, ()) if x.dataset.id == key), ())

    def schema(self, entity: str) -> DatasetSchema | None:
        return self._schemas.get(entity)

    def of(self, dataset: Dataset) -> list[str]:
        """The columns a dataset has itself (an endpoint: its own, not those of its whole API)."""
        return [_name(f.name) for f in self._own.get(dataset.id, ())]

    def key(self, dataset: Dataset) -> list[str]:
        """The columns that stand for its rows."""
        return [_name(f.name) for f in self._own.get(dataset.id, ()) if f.primary_key]


def _keyed(schema: DatasetSchema | None) -> DatasetSchema | None:
    """The schema of an endpoint with its ``id`` as its key, as that of a table has its primary key."""
    if schema is None or schema.dataset.kind is not DatasetKind.API:
        return schema
    return replace(schema, fields=tuple(replace(f, primary_key=f.name.lower() == "id") for f in schema.fields))


def _columns(entity: int, name: str, schema: DatasetSchema | None, used: set[str], described: str) -> Iterator[Row]:
    """The declared fields of an entity, then the other columns its mappings name, then :data:`WHOLE`."""
    declared = {_name(f.name): f for f in schema.fields} if schema is not None else {}
    lineage = sorted(c for c in used if c not in declared and c != WHOLE)
    for column in (*declared, *lineage, *([WHOLE] if WHOLE in used else [])):
        field = declared.get(column) or SchemaField(column)
        if column == WHOLE:
            description = "The whole dataset"
        elif schema is not None and column in declared:
            description = field.description or f"Declared in {schema.source}, {described}"
        else:
            description = f"{described} in column lineage"
        data_type = WHOLE_TYPE if column == WHOLE else field.data_type[:_MAX_DATA_TYPE] or UNKNOWN_TYPE
        yield {
            "entity_id": entity, "schema": "", "table_name": name, "name": column,
            "data_type": data_type,
            "is_primary_key": field.primary_key,
            "is_nullable": field.nullable is not False, "is_unique": False, "description": description,
        }  # fmt: skip


# --------------------------------------------------------------------------------------------- entities
def _entity_names(datasets: Iterable[Dataset], project: str, apis: _Apis) -> dict[str, str]:
    """The entity of every dataset, by name: see the module docstring.

    Datasets of one name and one system are one entity (the endpoints of an API); where datasets of several
    systems have one name, each is named with its system, and where that is not enough, by its URI.
    """
    by_label: dict[str, list[Dataset]] = defaultdict(list)
    for dataset in datasets:
        label = apis.label(dataset, project) if dataset.kind is DatasetKind.API else _label(dataset)
        by_label[label].append(dataset)
    names: dict[str, str] = {}
    for label, group in by_label.items():
        if group[0].kind is DatasetKind.API or len({_system(d.namespace) for d in group}) == 1:
            names.update((d.id, _name(label)) for d in group)
            continue
        qualified = {d.id: f"{label} · {_system(d.namespace)}" for d in group}
        repeated = Counter(qualified.values())
        names.update((key, _name(name if repeated[name] == 1 else key)) for key, name in qualified.items())
    return names


def _label(dataset: Dataset) -> str:
    """What a dataset is called in its system, or its URI where nothing shorter names it."""
    name = dataset.name.strip()
    kind = dataset.kind
    if kind is DatasetKind.MARKET_DATA and name:
        return f"{_system(dataset.namespace)} · {name}"
    named = kind in (DatasetKind.TABLE, DatasetKind.STREAM, DatasetKind.QUEUE) or (
        kind is DatasetKind.FILE and dataset.namespace == "file"
    )
    return name if named and name.strip("/") else dataset.id


def _system(namespace: str) -> str:
    """A namespace as people name its system: ``positions.quant.internal``, ``kafka broker:9092``, ``warehouse``."""
    scheme, separator, rest = namespace.partition("://")
    if not separator:
        return namespace
    rest = rest.rstrip("/")
    return rest if scheme in ("http", "https") or not rest else f"{scheme} {rest}"


def _entity_type(dataset: Dataset) -> str:
    if dataset.kind is DatasetKind.STREAM and not _is_kafka(dataset.namespace):
        return "MESSAGE_QUEUE"
    return _ENTITY_TYPES.get(dataset.kind, "CUSTOM")


# -------------------------------------------------------------------------------------- processes, steps
class _Scopes:
    """The function of a module each access is in, and each flow by the access of its call."""

    def __init__(self, accesses: Iterable[Access], flows: Iterable[Flow] = ()) -> None:
        self._at: dict[tuple[str, SourceLocation], str] = {}
        self._lines: dict[str, dict[str, int]] = defaultdict(dict)  # by job: the first line each scope is at
        for access in accesses:
            scope = access.attributes.get("scope") or MODULE_SCOPE
            self._at.setdefault((access.job.id, access.location), scope)
            lines = self._lines[access.job.id]
            lines[scope] = min(lines.get(scope, access.location.line), access.location.line)
        for flow in flows:  # a function may only move data, by what it calls
            self._lines[flow.job.id].setdefault(self.of_flow(flow), flow.location.line)

    def of_access(self, access: Access) -> str:
        return access.attributes.get("scope") or MODULE_SCOPE

    def of_flow(self, flow: Flow) -> str:
        return flow.scope or self._at.get((flow.job.id, flow.location), MODULE_SCOPE)

    def of_job(self, job: Job) -> list[str]:
        """The scopes of a job: its module code first, then its functions in the order of the file."""
        lines = self._lines.get(job.id, {})
        return sorted(lines, key=lambda s: (s != MODULE_SCOPE, lines[s], s))


@dataclass(frozen=True, slots=True)
class _Unit:
    """What one process documents: a workflow, a module, an object or a class of a module that has several."""

    namespace: str
    root: str
    owner: str = ""


class _Steps:
    """The process and step of every use of data: a task is a step of its workflow's process, a function of a
    module a step of the module's process (see the module docstring)."""

    def __init__(self, jobs: Iterable[Job], scopes: _Scopes, handlers: _Handlers) -> None:
        jobs = list(jobs)
        self.found: dict[tuple[str, str], _Step] = {}
        self._tasks: set[str] = set()
        self._add_operations({job.id: job for job in jobs}, handlers)
        jobs = [job for job in jobs if job.id not in handlers.jobs]
        families: dict[_Unit, list[Job]] = defaultdict(list)
        for job in jobs:
            families[_Unit(job.namespace, job.parent or job.name)].append(job)
        workflows = {unit: members for unit, members in families.items() if _is_workflow(unit.root, members)}
        modules: dict[_Unit, tuple[Job, list[str]]] = {}
        for unit, members in families.items():
            if unit not in workflows:
                for owner, owned in _by_owner(members[0], scopes.of_job(members[0])).items():
                    modules[replace(unit, owner=owner)] = members[0], owned
        titles = _process_titles(workflows, {unit: job for unit, (job, _) in modules.items()})
        for unit, members in workflows.items():
            self._add_workflow(_process_name(titles[unit], unit), unit.root, members)
        for unit, (job, owned) in modules.items():
            for order, scope in enumerate(owned):
                file = PurePosixPath(job.source_path).name or job.name
                step = file if scope == MODULE_SCOPE else _action(scope.removeprefix(f"{unit.owner}."))
                self.found[(job.id, scope)] = _Step(_process_name(titles[unit], unit), _name(step), order, job, scope)

    def _add_operations(self, jobs: Mapping[str, Job], handlers: _Handlers) -> None:
        """A process per API: ``Manage orders``, ``View dashboard``; its steps are what can be asked of it."""
        taken: set[tuple[str, str]] = set()
        operations = sorted(
            ((job, scope, o) for (job, scope), o in handlers.operations.items() if job in jobs),
            key=lambda found: (found[2].api, found[0], found[2].access.location.line),
        )
        for order, (key, scope, operation) in enumerate(operations):
            job = jobs[key]
            resource = operation.api.removesuffix(" API")
            verb = "Manage" if handlers.changes(operation.api) else "View"
            process = _process_name(f"{verb} {_phrase([resource])}", _Unit(job.namespace, resource))
            step = _action(scope)
            if (process, step) in taken:  # two modules serve the API
                step = f"{step} ({_module_title(PurePosixPath(job.source_path))})"
            if (process, step) in taken:
                step = f"{step} {order}"
            taken.add((process, step))
            self.found[(key, scope)] = _Step(process, _name(step), order, job, scope, operation)

    def _add_workflow(self, process: str, root: str, members: list[Job]) -> None:
        taken: set[str] = set()
        for order, job in enumerate(_dependency_order(members, root)):
            step = job.name.removeprefix(f"{root}.") if job.name != root else PurePosixPath(root).name or root
            step = job.name if step in taken else step  # a task named like its workflow's file
            taken.add(step)
            if job.title and job.name != root:
                step = f"{step} {job.title}"
            self.found[(job.id, "")] = _Step(process, _name(step), order, job)
            self._tasks.add(job.id)

    def of(self, job: Job, scope: str) -> _Step | None:
        return self.found.get((job.id, "" if job.id in self._tasks else scope))

    def __iter__(self) -> Iterator[_Step]:
        return iter(self.found.values())


def _is_workflow(root: str, members: list[Job]) -> bool:
    return len(members) > 1 or any(job.parent for job in members) or members[0].name != root


def _by_owner(job: Job, scopes: list[str]) -> dict[str, list[str]]:
    """The scopes of a module by the object or class they are members of (``usersApi.getUser``), where it has
    several; ``""`` for its other functions and its module code - and for all of a module with one object."""
    owned: dict[str, list[str]] = defaultdict(list)
    for scope in scopes:
        owner, separator, _ = scope.partition(".")
        nested = job.language == "python" and not owner.lstrip("_")[:1].isupper()  # a function in a function
        owned[owner if separator and not nested else ""].append(scope)
    return owned if len(owned.keys() - {""}) > 1 else {"": scopes}


def _process_name(title: str, unit: _Unit) -> str:
    return _name(f"{title} · {unit.namespace}" if unit.namespace else title)


def _process_titles(workflows: Mapping[_Unit, list[Job]], modules: Mapping[_Unit, Job]) -> dict[_Unit, str]:
    """What each process is called: a workflow by its title (else its name), a module after its file - with
    more of its path where two would have one name, unless the others are below its directory -, an object of a
    module by its own name."""
    titles: dict[_Unit, str] = {}
    for unit, members in workflows.items():
        root = next((job for job in members if job.name == unit.root), None)
        titles[unit] = root.title if root is not None and root.title else unit.root
    depth = dict.fromkeys(modules, 0)
    named: dict[_Unit, str] = {}
    counted: Counter[str] = Counter()
    for _ in range(8):  # more of the path, until every name is unique
        named = {u: _unit_title(u, job, depth[u]) for u, job in modules.items()}
        counted = Counter([*named.values(), *titles.values()])
        alike: dict[str, list[_Unit]] = defaultdict(list)
        for unit, title in named.items():
            alike[title].append(unit)
        repeated = [units for title, units in alike.items() if counted[title] > 1]
        if not repeated:
            break
        for units in repeated:
            outer = _outermost(units, modules) if counted[named[units[0]]] == len(units) else None
            for unit in units:
                depth[unit] += unit is not outer
    titles.update(
        (u, t if counted[t] == 1 else f"{modules[u].source_path} {u.owner}".strip()) for u, t in named.items()
    )
    return titles


def _outermost(units: list[_Unit], modules: Mapping[_Unit, Job]) -> _Unit | None:
    """The one whose directory holds the directories of all others (``api/users.py`` of ``api/admin/users.py``)."""
    directories = {unit: PurePosixPath(modules[unit].source_path).parent for unit in units}
    outer = min(units, key=lambda unit: len(directories[unit].parts))
    inside = (directories[outer] in directories[unit].parents for unit in units if unit != outer)
    return outer if all(inside) else None


def _unit_title(unit: _Unit, job: Job, more: int) -> str:
    """``usersApi`` is the *Users API client*, ``etl/load_prices.py`` is *Load prices*."""
    path = PurePosixPath(job.source_path)
    if unit.owner:
        title = _title([unit.owner]) or unit.owner
        title = f"{title} client" if title.endswith("API") else title
        return f"{_module_title(path, more - 1)} {title}" if more else title
    return _module_title(path, more)


def _module_title(path: PurePosixPath, more: int = 0) -> str:
    """A module as people name it: ``load_prices.py`` is *Load prices*, ``api/client.ts`` the *API client*."""
    stem = path.name.split(".", 1)[0] if not path.name.startswith(".") else path.name
    directories = [d for d in path.parts[:-1] if d.lower() not in _STRUCTURAL_DIRS and d not in ("/", ".", "..")]
    parts = [stem]
    wanted = more + (1 if stem.lower().strip("_") in _GENERIC_STEMS or not stem.strip("_") else 0)
    while wanted and directories:
        parts.insert(0, directories.pop())
        wanted -= 1
    return _title(parts) or path.as_posix()


def _title(names: Iterable[str]) -> str:
    """The words of identifiers as a title: ``load_prices`` is *Load prices*, ``usersApi`` *Users API*."""
    title = _phrase(names)
    return title[:1].upper() + title[1:]


def _phrase(names: Iterable[str]) -> str:
    found = [w for name in names for w in _WORDS.findall(name)]
    return " ".join(w.upper() if w.lower() in ACRONYMS else w.lower() for w in found)


def _action(scope: str) -> str:
    """What a function does, as its name says it: ``load_prices`` is *Load prices*."""
    return _title([scope.rpartition(".")[2]]) or scope


def _dependency_order(members: list[Job], root: str) -> list[Job]:
    """The parent first, then its tasks after the tasks they wait for (by name where that is undecided)."""
    by_name = {job.name: job for job in sorted(members, key=lambda j: j.name)}
    sorter: TopologicalSorter[str] = TopologicalSorter()
    for name, job in by_name.items():
        sorter.add(name, *(u for u in job.upstream if u in by_name and u != name))
    try:
        order = list(sorter.static_order())
    except CycleError:
        order = list(by_name)
    return [by_name[name] for name in sorted(order, key=lambda n: n != root)]


# ------------------------------------------------------------------------------------------------ mappings
@dataclass(frozen=True, slots=True)
class _Model:
    """How the uses of data become mappings of columns."""

    names: Mapping[str, str]
    attributes: _Attributes
    scopes: _Scopes
    steps: _Steps

    def mappings(self, graph: LineageGraph) -> set[_Mapping]:
        found: set[_Mapping] = set()
        sources: set[tuple[str, str, str]] = set()  # (process, step, dataset) a flow explains
        targets: set[tuple[str, str, str]] = set()
        for flow in graph.flows:
            step = self.steps.of(flow.job, self.scopes.of_flow(flow))
            if flow.source.id in self.names and flow.target.id in self.names and step is not None:
                found.update(self._flow(flow, step))
                sources.add((step.process, step.name, flow.source.id))
                targets.add((step.process, step.name, flow.target.id))
        for access in graph.accesses:
            step = self.steps.of(access.job, self.scopes.of_access(access))
            if access.dataset.id in self.names and step is not None and access.mode is not AccessMode.REFERENCE:
                key = (step.process, step.name, access.dataset.id)
                usage = _access_usage(access, read=key in sources, written=key in targets)
                if usage:
                    entity = self.names[access.dataset.id]
                    found.update(
                        _Mapping(step.process, step.name, usage, entity, column)
                        for column in self._columns_of(access, usage)
                    )
                    if step.operation is None:  # which rows a request deletes is its path's to say
                        found.update(
                            _Mapping(step.process, step.name, "READ", entity, _name(column))
                            for column in _listed(access, CONDITION_ATTRIBUTE)
                        )
        return found

    def _flow(self, flow: Flow, step: _Step) -> Iterator[_Mapping]:
        """The columns a flow maps, with the operation of the request that moves them."""
        source, target = self.names[flow.source.id], self.names[flow.target.id]
        usage = step.operation.usage if step.operation is not None and flow.source.kind is DatasetKind.API else "READ"
        by_column = False
        for column in flow.columns:
            read = _name(column.source_column)
            if column.is_dataset_level:  # a filter / join / grouping input: read, no target column
                yield _Mapping(step.process, step.name, "READ", source, read)
            else:
                by_column = True
                yield _Mapping(step.process, step.name, usage, source, read, target, _name(column.target_column))
        if not by_column:
            for read, written in self._whole_flow(flow.source, flow.target):
                yield _Mapping(step.process, step.name, usage, source, read, target, written)

    def _whole_flow(self, source: Dataset, target: Dataset) -> list[tuple[str, str]]:
        """The columns of a flow known only as a whole: those of one name; else the rows of one become rows of the
        other, where both say what their columns are; else every column there is."""
        read, written = self.attributes.of(source), self.attributes.of(target)
        named = {w.replace("_", "").lower(): w for w in written}
        alike = [(r, named[n]) for r in read if (n := r.replace("_", "").lower()) in named]
        if alike:
            return alike
        whole = (self.attributes.key(target) or [WHOLE])[0]
        if written:
            return [((self.attributes.key(source) or read or [WHOLE])[0], whole)]
        return [(r, WHOLE) for r in read or [WHOLE]]

    def _columns_of(self, access: Access, usage: str) -> list[str]:
        """The columns an access uses: those its evidence names, the key of the rows it deletes or an ORM loads for
        no flow the scan knows, else every column the dataset declares, else :data:`WHOLE`."""
        named = _listed(access, COLUMNS_ATTRIBUTE)
        if named and not (usage == "DELETE" and access.mode.writes):
            return [_name(c) for c in named]
        rows = usage == "DELETE" or (usage == "READ" and "model" in access.attributes)
        return (self.attributes.key(access.dataset) if rows else []) or self.attributes.of(access.dataset) or [WHOLE]


def _listed(access: Access, attribute: str) -> list[str]:
    """The columns an attribute of an access lists."""
    return list(dict.fromkeys(c.strip() for c in access.attributes.get(attribute, "").split(",") if c.strip()))


def _access_usage(access: Access, *, read: bool, written: bool) -> str:
    """What an access does (``""``: the flows of its step that ``read`` or ``written`` the dataset say it): the HTTP
    method of a call, the statement of SQL, else whether it reads, writes or both.

    A flow says that data moves, so what it leaves out is said besides: the columns an access names, and that
    rows are updated or deleted.
    """
    statement = _STATEMENT_USAGES.get(access.attributes.get("statement", "").upper())
    named = bool(access.attributes.get(COLUMNS_ATTRIBUTE))
    reads = access.mode.reads and (named or not read)
    writes = access.mode.writes and (named or statement is not None or not written)
    usage = _USAGES.get((reads, writes), "")
    if not usage:
        return ""
    method = access.attributes.get("http_method", "").upper()
    if access.dataset.kind is DatasetKind.API and method in _HTTP_USAGES:
        return _HTTP_USAGES[method] if writes or _HTTP_USAGES[method] == "READ" else usage
    if writes:
        return statement or usage
    return usage


def _one_target_per_use(mappings: Iterable[_Mapping]) -> list[_Mapping]:
    """The mappings, with one at most of each use (Entitix would skip the others): see the module docstring."""
    by_use: dict[tuple[str, str, str, str, str], list[_Mapping]] = defaultdict(list)
    for mapping in mappings:
        by_use[mapping.use].append(mapping)
    fitted: list[_Mapping] = []
    for group in by_use.values():
        targeted = [m for m in group if m.target]
        if len(targeted) > 1:
            fitted.extend(replace(m, part=m.target_label) for m in targeted)
        else:  # one mapping, or a read without a target and the read into a target that includes it
            fitted.extend(targeted or group)
    return sorted(fitted)


def _processes(steps: _Steps, mappings: Iterable[_Mapping], described: str, models: Mapping[str, int]) -> list[Row]:
    """The processes some of whose steps use data, with the steps of a workflow and the steps that use data."""
    parts: dict[tuple[str, str], set[str]] = defaultdict(set)
    used: set[tuple[str, str]] = set()
    for mapping in mappings:
        used.add((mapping.process, mapping.step))
        if mapping.part:
            parts[(mapping.process, mapping.step)].add(mapping.part)
    processes = {process for process, _ in used}
    by_process: dict[str, list[_Step]] = defaultdict(list)
    for step in steps:
        task = not step.scope and bool(step.job.parent)  # a task of a workflow, used or not
        if step.process in processes and (task or (step.process, step.name) in used):
            by_process[step.process].append(step)
    rows: list[Row] = []
    for index, (process, members) in enumerate(sorted(by_process.items()), start=1):
        members.sort(key=lambda s: s.order)
        ordered = [(step, part) for step in members for part in ("", *sorted(parts[(process, step.name)]))]
        rows.append({
            "id": index, "project_id": models[process], "name": process,
            "description": _about(members, described),
            "steps": [_step_row(step, part, order) for order, (step, part) in enumerate(ordered)],
        })  # fmt: skip
    return rows


def _about(steps: Sequence[_Step], described: str) -> str:
    """Where a process is: an API of the code base, or its files."""
    operation = steps[0].operation
    if operation is not None:
        return f"What requests to the {operation.api} do with data, in {_where(steps)}, {described}"
    return f"{steps[0].job.language} {_where(steps)}, {described}"


def _where(steps: Sequence[_Step]) -> str:
    paths = sorted({step.job.source_path for step in steps})
    return paths[0] if len(paths) == 1 else f"{PurePosixPath(paths[0]).parent.as_posix()} ({len(paths)} files)"


def _step_row(step: _Step, part: str, order: int) -> Row:
    """A step, named for what it does; where it does it is in its metadata (a description widens its box in
    Entitix's process diagram, over the next one)."""
    job = step.job
    metadata = {"job": job.name, "path": job.source_path, "language": job.language}
    if step.scope and step.scope != MODULE_SCOPE:
        metadata["function"] = step.scope
    if job.title:
        metadata["title"] = job.title
    if step.operation is not None:
        metadata["request"] = f"{', '.join(step.operation.methods)} /{step.operation.access.dataset.name.lstrip('/')}"
        if step.operation.summary:
            metadata["summary"] = step.operation.summary
    return {
        "name": _part_name(step.name, part),
        "step_type": "TASK",
        "order_index": order,
        "description": "",
        "step_metadata": {**metadata, "target": part} if part else metadata,
    }


def _part_name(step: str, part: str) -> str:
    return _name(f"{step} → {part}") if part else step


def _data_sources(datasets: Iterable[Dataset], described: str) -> list[Row]:
    """A data store per namespace, of the type of most of its datasets."""
    kinds: dict[str, Counter[DatasetKind]] = defaultdict(Counter)
    for dataset in datasets:
        kinds[dataset.namespace][dataset.kind] += 1
    rows: list[Row] = []
    for namespace, counted in sorted(kinds.items()):
        kind = counted.most_common(1)[0][0]
        source_type = _SOURCE_TYPES.get(kind, "CUSTOM")
        if source_type == "KAFKA_CLUSTER" and not _is_kafka(namespace):
            source_type = "MQ_BROKER"
        host, port = _address(namespace)
        rows.append({
            "name": _name(namespace), "source_type": source_type, "host": host, "port": port,
            "description": f"{sum(counted.values())} datasets {described}",
        })  # fmt: skip
    return rows


def _address(namespace: str) -> tuple[str | None, int | None]:
    if "://" not in namespace:
        return None, None
    parts = split_url(namespace)
    try:
        return parts.hostname, parts.port
    except ValueError:  # not a port number
        return parts.hostname, None


def _is_kafka(namespace: str) -> bool:
    return namespace.split(":", 1)[0].lower() in {"kafka", "confluent", "msk"}


def _name(text: str) -> str:
    return text if len(text) <= _MAX_NAME else text[: _MAX_NAME - 1] + "…"
