"""How Entitix imports a JSON document (its *Import* page), to check the ``entitix`` export against.

The rules of Entitix's import of an organization's data, for the data types the export writes:

* rows of a name Entitix already holds are skipped (systems, projects, entities and data stores by name, columns
  by entity and name, processes by data model and name, steps by process and name);
* an entity resolves its data models by the ids of the file, a column its entity by ``entity_id`` (else by
  ``schema.table_name``); a column that resolves no entity is an error;
* a mapping resolves its process by name, its step by name in the process and its columns by entity name
  (``schema.table`` or ``table``) and column name: an unresolved source column is an error, an unresolved
  target column is dropped without one (here: an error, since the export must not lose a flow);
* a mapping of a step, a source column and a usage that the step already has is skipped;
* types are Entitix's enumerations; names are at most 255 characters, data types 100.

Data types Entitix does not know are ignored by it (here: an error).
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

DATA_TYPES = frozenset({
    "systems", "projects", "entities", "columns", "relationships", "processes", "mappings", "glossary_terms",
    "data_sources", "column_level_mappings",
})  # fmt: skip
ENTITY_TYPES = frozenset({
    "TABLE", "VIEW", "KAFKA_TOPIC", "MESSAGE_QUEUE", "REST_API", "SOAP_SERVICE", "GRPC_SERVICE", "DB_LINK", "FILE",
    "REPORT", "DASHBOARD", "DATASET", "FEATURE_SET", "ML_MODEL", "CUSTOM",
})  # fmt: skip
SOURCE_TYPES = frozenset({"DATABASE", "KAFKA_CLUSTER", "API_GATEWAY", "MQ_BROKER", "FILE_SYSTEM", "CUSTOM"})
STEP_TYPES = frozenset({"START", "END", "TASK", "DECISION", "CUSTOM"})
USAGES = frozenset({"READ", "WRITE", "UPDATE", "VALIDATE", "DELETE"})
MAX_NAME = 255
MAX_DATA_TYPE = 100

type Row = Mapping[str, Any]


@dataclass
class Imported:
    created: Counter[str] = field(default_factory=Counter)
    skipped: Counter[str] = field(default_factory=Counter)
    errors: list[str] = field(default_factory=list)
    flows: set[tuple[str, str]] = field(default_factory=set)
    """Column lineage Entitix draws: (source ``entity.column``, target ``entity.column``)."""
    uses: set[tuple[str, str, str, str]] = field(default_factory=set)
    """What steps do with columns: (process, step, usage, ``entity.column``)."""


def import_document(document: Mapping[str, Sequence[Row]]) -> Imported:
    """What importing ``document`` into an empty organization creates, skips and rejects."""
    return _Import(document).run()


class _Import:
    def __init__(self, document: Mapping[str, Sequence[Row]]) -> None:
        self.document = document
        self.out = Imported()
        self.held: dict[str, set[object]] = {}
        self.ids: dict[str, dict[object, str]] = {"systems": {}, "projects": {}, "entities": {}}
        self.column_keys: set[tuple[str, str]] = set()
        self.step_names: dict[str, set[str]] = {}

    def run(self) -> Imported:
        for data_type in sorted(set(self.document) - DATA_TYPES):
            self.error(f"data type {data_type!r} is ignored by Entitix")
        for data_type in ("systems", "projects", "entities", "columns", "processes", "mappings", "data_sources"):
            for row in self.document.get(data_type, []):
                getattr(self, data_type)(row)
        return self.out

    def error(self, message: str) -> None:
        self.out.errors.append(message)

    def add(self, data_type: str, key: object) -> bool:
        held = self.held.setdefault(data_type, set())
        if key in held:
            self.out.skipped[data_type] += 1
            return False
        held.add(key)
        self.out.created[data_type] += 1
        return True

    def name(self, data_type: str, row: Row, limit: int = MAX_NAME) -> str:
        name = str(row.get("name", "")).strip()
        if not name or len(name) > limit:
            self.error(f"{data_type}: name {name[:60]!r} is empty or longer than {limit}")
        return name

    def named(self, data_type: str, row: Row) -> None:
        name = self.name(data_type, row)
        self.add(data_type, name)
        if data_type in self.ids:
            self.ids[data_type][row.get("id")] = name

    def systems(self, row: Row) -> None:
        self.named("systems", row)

    def projects(self, row: Row) -> None:
        if row.get("system_id") is not None and row["system_id"] not in self.ids["systems"]:
            self.error(f"project {row.get('name')!r}: unknown system {row['system_id']}")
        self.named("projects", row)

    def entities(self, row: Row) -> None:
        if row.get("entity_type", "TABLE") not in ENTITY_TYPES:
            self.error(f"entity {row.get('name')!r}: entity type {row.get('entity_type')!r}")
        if not set(row.get("project_ids") or [row.get("project_id")]) <= self.ids["projects"].keys():
            self.error(f"entity {row.get('name')!r}: unknown data model")
        self.named("entities", row)

    def columns(self, row: Row) -> None:
        name = self.name("columns", row)
        entity = self.ids["entities"].get(row.get("entity_id")) or self.entity(row.get("schema"), row.get("table_name"))
        if entity is None:
            self.error(f"column {name!r}: cannot resolve entity")
        elif len(str(row.get("data_type", "TEXT"))) > MAX_DATA_TYPE:
            self.error(f"column {entity}.{name}: data type longer than {MAX_DATA_TYPE}")
        elif self.add("columns", (entity, name)):
            self.column_keys.add((entity, name))

    def processes(self, row: Row) -> None:
        name = self.name("processes", row)
        if row.get("project_id") not in self.ids["projects"]:
            self.error(f"process {name!r}: unknown data model")
        self.add("processes", (row.get("project_id"), name))
        steps = self.step_names.setdefault(name, set())
        for step in row.get("steps", []):
            step_name = self.name("steps", step)
            if step.get("step_type", "TASK") not in STEP_TYPES:
                self.error(f"step {step_name!r}: step type {step.get('step_type')!r}")
            if not isinstance(step.get("order_index", 0), int):
                self.error(f"step {step_name!r}: order index {step.get('order_index')!r}")
            if self.add("steps", (name, step_name)):
                steps.add(step_name)

    def mappings(self, row: Row) -> None:
        process, step, usage = row.get("process_name", ""), row.get("step_name", ""), row.get("usage_type", "READ")
        source = self.column(row, "source")
        if step not in self.step_names.get(process, ()):
            self.error(f"mapping: step {step!r} not found in process {process!r}")
        elif source not in self.column_keys:
            self.error(f"mapping: source column {'.'.join(source)!r} not found")
        elif usage not in USAGES:
            self.error(f"mapping: usage type {usage!r}")
        else:
            target = self.column(row, "target") if row.get("target_table") and row.get("target_column") else None
            if target is not None and target not in self.column_keys:
                self.error(f"mapping: target column {'.'.join(target)!r} not found, the flow would be lost")
            if self.add("mappings", (process, step, source, usage)):
                self.out.uses.add((process, step, usage, ".".join(source)))
                if target is not None:
                    self.out.flows.add((".".join(source), ".".join(target)))

    def data_sources(self, row: Row) -> None:
        if row.get("source_type", "CUSTOM") not in SOURCE_TYPES:
            self.error(f"data source {row.get('name')!r}: source type {row.get('source_type')!r}")
        if row.get("port") is not None and not isinstance(row["port"], int):
            self.error(f"data source {row.get('name')!r}: port {row['port']!r}")
        self.named("data_sources", row)

    def column(self, row: Row, side: str) -> tuple[str, str]:
        schema, table = row.get(f"{side}_schema", ""), row.get(f"{side}_table", "")
        return (f"{schema}.{table}" if schema else table), row.get(f"{side}_column", "")

    def entity(self, schema: str | None, table: str | None) -> str | None:
        name = f"{schema}.{table}" if schema else (table or "")
        return name if name in self.held.get("entities", ()) else None
