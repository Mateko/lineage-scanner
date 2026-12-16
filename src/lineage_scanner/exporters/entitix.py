"""Entitix import file: the scan as the data model, processes and data flows that Entitix imports.

Entitix (https://entitix.tech) imports a JSON document of rows by data type on the *Import* page of an
organization, format *JSON*. It matches what it already holds by name and skips it, so importing a later scan adds
only what is new. The scan becomes:

* a system and a data model named after the scanned project (``systems``, ``projects``);
* an entity per dataset (``entities``), typed by its kind and named as its system names it, as Entitix's own
  data models do: a table by its SQL name, a file by its path, a topic or a queue by its name, market data by its
  vendor and instrument, an object or a database by its URI. An API is one entity, named by its host
  (``positions.quant.internal``; the relative URLs of the code base are its own API, ``<project> API``). Where
  datasets of two systems would have one name, the system follows it (``orders · warehouse``). The URI is in the
  description. A data store per namespace (``data_sources``);
* its columns (``columns``): the endpoints of an API (``/orders/{id}``, typed by their HTTP methods, the fields
  of their payloads in the description); the fields a schema declares for any other dataset - the columns of a
  table (DDL, dbt, ORM models, warehouse catalog, infrastructure), the fields of a message (AsyncAPI) - in their
  order, with their types, nullability, primary keys and descriptions, then the other columns its column lineage
  names. Entitix draws lineage between columns, so a dataset whose flows or uses are known only as a whole gets
  the column :data:`WHOLE`;
* a process per job that moves data (``processes``), named ``<job> · <project>`` (Entitix finds the process of a
  mapping by its name in the whole organization, so the processes of two code bases stay apart): the tasks of a
  workflow (an Airflow DAG, a Dagster or Prefect workflow, a Step Functions state machine) are its steps in
  dependency order, any other job is a process of one step named after its file. A job that only names data
  stores (a configuration file, a CI workflow) is no process;
* what each step does with columns (``mappings``): ``READ`` of a source column into its target column, ``READ`` of
  ``*`` into ``*`` for a flow known only as a whole, ``READ`` without a target for a column a filter, join or
  grouping reads, ``READ`` / ``WRITE`` / ``UPDATE`` of ``*`` for the other reads and writes of the job. Entitix
  counts the target column of a mapping as written.

Entitix keeps one mapping of a step, a column and a usage, and skips the others of an import. So that no flow is
lost, a read without a target is left out where the step also maps the column to a target, and a column a step
maps to several target columns is mapped, for each of them, by a step of its own named ``<step> → <target>``.

Entitix documents what the code base does: the evidence of its tests (pytest, Jest, Playwright and the like) is
left out, and so are datasets no evidence is sure of (a string that only looks like a path), dynamic datasets
(named only at runtime) and references (grants, links).
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from functools import reduce
from graphlib import CycleError, TopologicalSorter
from pathlib import PurePosixPath
from typing import Any, Final
from urllib.parse import urlsplit

from lineage_scanner.discovery.files import is_test_path
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    Confidence,
    Dataset,
    DatasetKind,
    DatasetSchema,
    Flow,
    Job,
    SchemaField,
)
from lineage_scanner.exporters.base import ExportContext, Exporter, inventory

WHOLE: Final = "*"
"""The column that stands for a whole dataset."""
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
        if self.target_column == WHOLE:
            return self.target
        return (
            f"{self.target} {self.target_column}"
            if self.target_column.startswith("/")
            else (f"{self.target}.{self.target_column}")
        )  # an endpoint of an API, or a column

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
    names = _entity_names(datasets, project)
    steps = _steps(graph.jobs.values())
    mappings = _one_target_per_use(_mappings(graph, names, steps))
    used: dict[str, set[str]] = defaultdict(set)  # by entity: the columns the mappings name
    for mapping in mappings:
        used[mapping.source].add(mapping.source_column)
        if mapping.target:
            used[mapping.target].add(mapping.target_column)

    members: dict[str, list[Dataset]] = defaultdict(list)  # by entity: its datasets
    for dataset in datasets:
        members[names[dataset.id]].append(dataset)
    entities: list[Row] = []
    column_rows: list[Row] = []
    rows = {row.dataset.id: row for row in inventory(graph)}
    methods = _methods(graph.accesses)
    for entity_id, (name, group) in enumerate(sorted(members.items()), start=1):
        found = rows.get(group[0].id)
        where = f" at {found.first_location}" if found is not None and found.first_location else ""
        entities.append({
            "id": entity_id, "name": name, "entity_type": _entity_type(group[0]),
            "description": f"{_what(group)}, {described}{where}", "project_id": 1, "project_ids": [1],
        })  # fmt: skip
        if group[0].kind is DatasetKind.API:
            column_rows.extend(_endpoints(entity_id, name, group, methods, graph.schemas, described))
            continue
        schemas = [graph.schemas[d.id] for d in group if d.id in graph.schemas]
        schema = reduce(DatasetSchema.merged, schemas) if schemas else None
        column_rows.extend(_columns(entity_id, name, schema, used[name], described))
    return {
        "systems": [
            {"id": 1, "name": project, "description": f"Code base scanned by lineage-scanner {context.version}"}
        ],
        "projects": [{"id": 1, "name": project, "system_id": 1, "description": f"Data flows {described}"}],
        "entities": entities,
        "columns": [{"id": index, **row} for index, row in enumerate(column_rows, start=1)],
        "processes": _processes(steps, mappings, described),
        "mappings": [mapping.row() for mapping in mappings],
        "data_sources": _data_sources(documented, described),
    }


def _documented(graph: LineageGraph) -> LineageGraph:
    """What Entitix documents: the evidence outside the tests, of the data some of it is sure of.

    Data is what the code base uses (reads, writes, calls) or a schema declares - not what it only mentions (a
    URL, a path in a script) -, named as more than a placeholder (not ``{table}``), and no file of a web site (a
    page, a script, a style, an image, a font).
    """
    production = graph.restricted(
        (a for a in graph.accesses if not is_test_path(a.location.path)),
        (f for f in graph.flows if not is_test_path(f.location.path)),
    )
    used = {a.dataset.id for a in production.accesses if a.mode is not AccessMode.REFERENCE}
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


def _is_data(dataset: Dataset) -> bool:
    if _PLACEHOLDERS.search(dataset.name) and not _PLACEHOLDERS.sub("", dataset.name).strip("./_-:"):
        return False  # named only by a placeholder: {table}
    if dataset.kind not in (DatasetKind.FILE, DatasetKind.OBJECT_STORE):
        return True
    path = dataset.name.lower().rstrip("/")
    return not path.endswith(_WEB_FILES) and PurePosixPath(path).name not in _WEB_NAMES


def _what(group: list[Dataset]) -> str:
    """The datasets of an entity: their URI, or the API and how many endpoints of it the code base uses."""
    first = group[0]
    if first.kind is not DatasetKind.API:
        return ", ".join(d.id for d in group)
    endpoints = len({_endpoint(d) for d in group})
    where = "called by relative URLs" if first.namespace == "endpoint" else f"at {first.namespace}"
    return f"The API {where}, {endpoints} endpoint{'s' if endpoints > 1 else ''}"


def _methods(accesses: Iterable[Access]) -> dict[str, set[str]]:
    """The HTTP methods each endpoint is called with, by dataset."""
    methods: dict[str, set[str]] = defaultdict(set)
    for access in accesses:
        method = access.attributes.get("http_method", "").upper()
        if method and access.dataset.kind is DatasetKind.API:
            methods[access.dataset.id].add(method)
    return methods


def _endpoints(
    entity: int,
    name: str,
    group: list[Dataset],
    methods: Mapping[str, set[str]],
    schemas: Mapping[str, DatasetSchema],
    described: str,
) -> Iterator[Row]:
    """The endpoints of an API entity: by path, typed by the HTTP methods they are called with."""
    members: dict[str, set[str]] = defaultdict(set)  # by endpoint: its datasets
    for dataset in group:
        members[_endpoint(dataset)].add(dataset.id)
    for endpoint, ids in sorted(members.items()):
        called = sorted({m for key in ids for m in methods.get(key, ())}, key=_method_order)
        fields = [f for key in sorted(ids) if key in schemas for f in schemas[key].fields]
        payload = ", ".join(f"{f.name} {f.data_type}".strip() for f in fields)
        description = f"{', '.join(sorted(ids))}, {described}" + (f"; fields: {payload}" if payload else "")
        yield {
            "entity_id": entity, "schema": "", "table_name": name, "name": _name(endpoint),
            "data_type": (", ".join(called) or "HTTP")[:_MAX_DATA_TYPE], "is_primary_key": False,
            "is_nullable": True, "is_unique": False, "description": description,
        }  # fmt: skip


def _endpoint(dataset: Dataset) -> str:
    """The path of an endpoint, without query string or fragment: the column of its API."""
    return "/" + dataset.name.strip().split("#", 1)[0].split("?", 1)[0].lstrip("/")


def _method_order(method: str) -> tuple[int, str]:
    order = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE")
    return (order.index(method) if method in order else len(order), method)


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
            "data_type": data_type, "is_primary_key": field.primary_key,
            "is_nullable": field.nullable is not False, "is_unique": False, "description": description,
        }  # fmt: skip


def _entity_names(datasets: Iterable[Dataset], project: str) -> dict[str, str]:
    """The entity of every dataset, by name: see the module docstring.

    Datasets of one name and one system are one entity (the endpoints of an API); where datasets of several
    systems have one name, each is named with its system, and where that is not enough, by its URI.
    """
    by_label: dict[str, list[Dataset]] = defaultdict(list)
    for dataset in datasets:
        by_label[_label(dataset, project)].append(dataset)
    names: dict[str, str] = {}
    for label, group in by_label.items():
        if len({_system(d.namespace) for d in group}) == 1:
            names.update((d.id, _name(label)) for d in group)
            continue
        qualified = {d.id: f"{label} · {_system(d.namespace)}" for d in group}
        repeated = Counter(qualified.values())
        names.update((key, _name(name if repeated[name] == 1 else key)) for key, name in qualified.items())
    return names


def _label(dataset: Dataset, project: str) -> str:
    """What a dataset is called in its system (an endpoint: its API), or its URI where nothing shorter names it."""
    name = dataset.name.strip()
    kind = dataset.kind
    if kind is DatasetKind.API:
        return f"{project} API" if dataset.namespace == "endpoint" else _system(dataset.namespace)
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


def _steps(jobs: Iterable[Job]) -> dict[str, _Step]:
    """The process and step of every job: a task is a step of its parent's process, any other job its own."""
    families: dict[tuple[str, str], list[Job]] = defaultdict(list)
    for job in jobs:
        families[(job.namespace, job.parent or job.name)].append(job)
    found: dict[str, _Step] = {}
    for (namespace, root), members in families.items():
        process = _name(f"{root} · {namespace}" if namespace else root)
        taken: set[str] = set()
        for order, job in enumerate(_dependency_order(members, root)):
            step = job.name.removeprefix(f"{root}.") if job.name != root else PurePosixPath(root).name or root
            step = job.name if step in taken else step  # a task named like its workflow's file
            taken.add(step)
            found[job.id] = _Step(process, _name(step), order, job)
    return found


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


def _mappings(graph: LineageGraph, names: Mapping[str, str], steps: Mapping[str, _Step]) -> set[_Mapping]:
    found: set[_Mapping] = set()
    sources: set[tuple[str, str]] = set()  # (job, dataset) pairs a flow explains
    targets: set[tuple[str, str]] = set()
    for flow in graph.flows:
        if flow.source.id in names and flow.target.id in names and flow.job.id in steps:
            found.update(_flow_mappings(flow, names, steps[flow.job.id]))
            sources.add((flow.job.id, flow.source.id))
            targets.add((flow.job.id, flow.target.id))
    for access in graph.accesses:
        if access.dataset.id in names and access.job.id in steps and access.mode is not AccessMode.REFERENCE:
            usage = _access_usage(access, sources, targets)
            if usage:
                step = steps[access.job.id]
                found.add(_Mapping(step.process, step.name, usage, names[access.dataset.id], _whole(access.dataset)))
    return found


def _flow_mappings(flow: Flow, names: Mapping[str, str], step: _Step) -> Iterator[_Mapping]:
    """The columns a flow maps; an endpoint stands for the fields of its payload."""
    source, target = names[flow.source.id], names[flow.target.id]
    by_column = False
    for column in flow.columns:
        read = _column_of(flow.source, column.source_column)
        if column.is_dataset_level:  # a filter / join / grouping input: read, no target column
            yield _Mapping(step.process, step.name, "READ", source, read)
        else:
            by_column = True
            written = _column_of(flow.target, column.target_column)
            yield _Mapping(step.process, step.name, "READ", source, read, target, written)
    if not by_column:
        yield _Mapping(step.process, step.name, "READ", source, _whole(flow.source), target, _whole(flow.target))


def _column_of(dataset: Dataset, column: str) -> str:
    return _name(_endpoint(dataset) if dataset.kind is DatasetKind.API else column)


def _whole(dataset: Dataset) -> str:
    """The column of a use of the whole dataset: :data:`WHOLE`, or the endpoint of an API."""
    return _column_of(dataset, WHOLE)


def _access_usage(access: Access, sources: set[tuple[str, str]], targets: set[tuple[str, str]]) -> str:
    """How a read / write no flow of its job explains uses the dataset (``""``: it is explained)."""
    key = (access.job.id, access.dataset.id)
    return _USAGES.get((access.mode.reads and key not in sources, access.mode.writes and key not in targets), "")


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


def _processes(steps: Mapping[str, _Step], mappings: Iterable[_Mapping], described: str) -> list[Row]:
    """The processes some of whose steps use data, with all their steps."""
    parts: dict[tuple[str, str], set[str]] = defaultdict(set)
    used: set[str] = set()
    for mapping in mappings:
        used.add(mapping.process)
        if mapping.part:
            parts[(mapping.process, mapping.step)].add(mapping.part)
    by_process: dict[str, list[_Step]] = defaultdict(list)
    for step in steps.values():
        if step.process in used:
            by_process[step.process].append(step)
    rows: list[Row] = []
    for index, (process, members) in enumerate(sorted(by_process.items()), start=1):
        members.sort(key=lambda s: s.order)
        root = members[0].job
        ordered = [(step, part) for step in members for part in ("", *sorted(parts[(process, step.name)]))]
        rows.append({
            "id": index, "project_id": 1, "name": process,
            "description": f"{root.language} {root.source_path}, {described}",
            "steps": [_step_row(step, part, order) for order, (step, part) in enumerate(ordered)],
        })  # fmt: skip
    return rows


def _step_row(step: _Step, part: str, order: int) -> Row:
    job = step.job
    metadata = {"job": job.name, "path": job.source_path, "language": job.language}
    return {
        "name": _part_name(step.name, part),
        "step_type": "TASK",
        "order_index": order,
        "description": f"What {step.name} writes to {part}" if part else f"{job.source_path} ({job.language})",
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
    parts = urlsplit(namespace)
    try:
        return parts.hostname, parts.port
    except ValueError:  # not a port number
        return parts.hostname, None


def _is_kafka(namespace: str) -> bool:
    return namespace.split(":", 1)[0].lower() in {"kafka", "confluent", "msk"}


def _name(text: str) -> str:
    return text if len(text) <= _MAX_NAME else text[: _MAX_NAME - 1] + "…"
