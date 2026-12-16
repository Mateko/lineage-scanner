"""Entitix import file: the scan as the data model, processes and data flows that Entitix imports.

Entitix (https://entitix.tech) imports a JSON document of rows by data type on the *Import* page of an
organization, format *JSON*. It matches what it already holds by name and skips it, so importing a later scan adds
only what is new. The scan becomes:

* a system and a data model named after the scanned project (``systems``, ``projects``);
* an entity per dataset (``entities``), typed by its kind: a table by its SQL name (by its URI when two systems
  have a table of that name), anything else by its URI; a data store per namespace (``data_sources``);
* its columns (``columns``): the fields a schema declares - the columns of a table (DDL, dbt, warehouse catalog,
  infrastructure), the attributes of an API endpoint or a message (OpenAPI, AsyncAPI) - in their order, with
  their types, nullability, primary keys and descriptions, then the other columns its column lineage names.
  Entitix draws lineage between columns, so a dataset whose flows or uses are known only as a whole gets the
  column :data:`WHOLE`;
* a process per job (``processes``): the tasks of a workflow (an Airflow DAG, a Dagster or Prefect workflow, a
  Step Functions state machine) are its steps in dependency order, any other job is a process of one step;
* what each step does with columns (``mappings``): ``READ`` of a source column into its target column, ``READ`` of
  ``*`` into ``*`` for a flow known only as a whole, ``READ`` without a target for a column a filter, join or
  grouping reads, ``READ`` / ``WRITE`` / ``UPDATE`` of ``*`` for the other reads and writes of the job. Entitix
  counts the target column of a mapping as written.

Entitix keeps one mapping of a step, a column and a usage, and skips the others of an import. So that no flow is
lost, a read without a target is left out where the step also maps the column to a target, and a column a step
maps to several target columns is mapped, for each of them, by a step of its own named ``<step> → <target>``.

Dynamic datasets (named only at runtime) and references (grants, links) are left out.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from graphlib import CycleError, TopologicalSorter
from typing import Any, Final
from urllib.parse import urlsplit

from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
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
UNKNOWN_TYPE: Final = "UNKNOWN"
"""Data type of a column no schema types (Entitix requires one)."""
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
    datasets = sorted((d for d in graph.datasets.values() if not d.is_dynamic), key=lambda d: d.id)
    names = _entity_names(datasets)
    steps = _steps(graph.jobs.values())
    mappings = _one_target_per_use(_mappings(graph, names, steps))
    used: dict[str, set[str]] = defaultdict(set)  # by entity: the columns the mappings name
    for mapping in mappings:
        used[mapping.source].add(mapping.source_column)
        if mapping.target:
            used[mapping.target].add(mapping.target_column)

    entities: list[Row] = []
    column_rows: list[Row] = []
    rows = {row.dataset.id: row for row in inventory(graph)}
    for entity_id, dataset in enumerate(datasets, start=1):
        name = names[dataset.id]
        found = rows.get(dataset.id)
        where = f" at {found.first_location}" if found is not None and found.first_location else ""
        entities.append({
            "id": entity_id, "name": name, "entity_type": _entity_type(dataset),
            "description": f"{dataset.id}, {described}{where}", "project_id": 1, "project_ids": [1],
        })  # fmt: skip
        column_rows.extend(_columns(entity_id, name, graph.schemas.get(dataset.id), used[name], described))
    return {
        "systems": [
            {"id": 1, "name": project, "description": f"Code base scanned by lineage-scanner {context.version}"}
        ],
        "projects": [{"id": 1, "name": project, "system_id": 1, "description": f"Data flows {described}"}],
        "entities": entities,
        "columns": [{"id": index, **row} for index, row in enumerate(column_rows, start=1)],
        "processes": _processes(steps, mappings, described),
        "mappings": [mapping.row() for mapping in mappings],
        "data_sources": _data_sources(datasets, described),
    }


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
        yield {
            "entity_id": entity, "schema": "", "table_name": name, "name": column,
            "data_type": field.data_type[:_MAX_DATA_TYPE] or UNKNOWN_TYPE, "is_primary_key": field.primary_key,
            "is_nullable": field.nullable is not False, "is_unique": False, "description": description,
        }  # fmt: skip


def _entity_names(datasets: Iterable[Dataset]) -> dict[str, str]:
    """Tables by their SQL name where it is unique in the scan, anything else by its URI."""
    datasets = list(datasets)
    tables = Counter(d.name for d in datasets if d.kind is DatasetKind.TABLE)
    return {d.id: _name(d.name if d.kind is DatasetKind.TABLE and tables[d.name] == 1 else d.id) for d in datasets}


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
        process = _name(f"{namespace}: {root}" if namespace else root)
        for order, job in enumerate(_dependency_order(members, root)):
            step = job.name.removeprefix(f"{root}.") if job.name != root else root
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
                found.add(_Mapping(step.process, step.name, usage, names[access.dataset.id], WHOLE))
    return found


def _flow_mappings(flow: Flow, names: Mapping[str, str], step: _Step) -> Iterator[_Mapping]:
    source, target = names[flow.source.id], names[flow.target.id]
    by_column = False
    for column in flow.columns:
        if column.is_dataset_level:  # a filter / join / grouping input: read, no target column
            yield _Mapping(step.process, step.name, "READ", source, _name(column.source_column))
        else:
            by_column = True
            yield _Mapping(step.process, step.name, "READ", source, _name(column.source_column), target,
                           _name(column.target_column))  # fmt: skip
    if not by_column:
        yield _Mapping(step.process, step.name, "READ", source, WHOLE, target, WHOLE)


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
    by_process: dict[str, list[_Step]] = defaultdict(list)
    for step in steps.values():
        by_process[step.process].append(step)
    parts: dict[tuple[str, str], set[str]] = defaultdict(set)
    for mapping in mappings:
        if mapping.part:
            parts[(mapping.process, mapping.step)].add(mapping.part)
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
