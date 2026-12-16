"""Parsers turning schema documents into :class:`RelationSchema` objects.

Supported inputs:

* dbt ``catalog.json`` (warehouse columns, :attr:`SchemaOrigin.CATALOG`) - entries under ``nodes`` and
  ``sources``; ``columns`` may be a mapping (dbt 1.x) or a list (documented for newer versions),
* dbt ``manifest.json`` and properties YAML (``models:`` / ``sources:`` / ``seeds:`` / ``snapshots:``) -
  documentation, possibly partial (:attr:`SchemaOrigin.DOCUMENTED`),
* plain mappings in JSON/YAML: ``{table: [col, ...]}``, ``{table: {col: type}}`` or nested
  ``{db: {table: {col: type}}}`` (optionally under a top-level ``tables`` key),
* ``information_schema.columns`` exports as CSV (``table_schema``, ``table_name``, ``column_name`` ...),
* CSV headers (dbt seeds).

dbt relations are registered under every name code may use for them: the model name (``ref('x')`` renders
to ``x``), ``<source>.<table>`` (``source('raw', 'trades')`` renders to ``raw.trades``) and the physical
``database.schema.identifier``.
"""

from __future__ import annotations

import csv
import io
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from typing import Any

from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaOrigin

_DBT_TABLE_RESOURCES = frozenset({"model", "seed", "snapshot"})
_INFO_SCHEMA_TABLE = ("table_catalog", "table_schema", "table_name")


class SchemaFormatError(ValueError):
    """A schema document does not have any supported shape."""


def is_dbt_artifact(data: object) -> bool:
    return isinstance(data, Mapping) and isinstance(data.get("metadata"), Mapping) and "nodes" in data


def dbt_artifact_relations(data: Mapping[str, Any], source: str) -> list[RelationSchema]:
    """Relations of a dbt ``catalog.json`` or ``manifest.json`` (told apart by their schema version)."""
    version = str(data.get("metadata", {}).get("dbt_schema_version", ""))
    if "catalog" in version or (not version and _looks_like_catalog(data)):
        return list(_catalog_relations(data, source))
    return list(_manifest_relations(data, source))


def _looks_like_catalog(data: Mapping[str, Any]) -> bool:
    return any(isinstance(entry, Mapping) and "metadata" in entry for entry in (data.get("nodes") or {}).values())


def _catalog_relations(data: Mapping[str, Any], source: str) -> Iterator[RelationSchema]:
    for section in ("nodes", "sources"):
        for unique_id, entry in (data.get(section) or {}).items():
            if not isinstance(entry, Mapping):
                continue
            metadata = entry.get("metadata") or {}
            columns = _catalog_columns(entry.get("columns"))
            physical = _join(metadata.get("database"), metadata.get("schema"), metadata.get("name"))
            for name in (physical, _logical_name(str(unique_id))):
                if name:
                    yield RelationSchema(name, columns, SchemaOrigin.CATALOG, source)


def _catalog_columns(columns: object) -> tuple[str, ...]:
    entries: list[Mapping[str, Any]] = []
    if isinstance(columns, Mapping):
        entries = [{"name": key, **(value if isinstance(value, Mapping) else {})} for key, value in columns.items()]
    elif isinstance(columns, list):
        entries = [c for c in columns if isinstance(c, Mapping)]
    entries.sort(key=lambda c: _int(c.get("index"), default=1 << 30))
    return tuple(str(c["name"]) for c in entries if c.get("name"))


def _manifest_relations(data: Mapping[str, Any], source: str) -> Iterator[RelationSchema]:
    for entry in (data.get("nodes") or {}).values():
        if not isinstance(entry, Mapping) or entry.get("resource_type") not in _DBT_TABLE_RESOURCES:
            continue
        columns = _documented_columns(entry.get("columns"))
        names = (
            entry.get("name"),
            entry.get("alias"),
            entry.get("relation_name"),
            _join(entry.get("database"), entry.get("schema"), entry.get("alias") or entry.get("name")),
        )
        yield from _relations(names, columns, SchemaOrigin.DOCUMENTED, source)
    for entry in (data.get("sources") or {}).values():
        if not isinstance(entry, Mapping):
            continue
        columns = _documented_columns(entry.get("columns"))
        source_names: tuple[object, ...] = (
            _join(entry.get("source_name"), entry.get("name")),
            entry.get("relation_name"),
            _join(entry.get("database"), entry.get("schema"), entry.get("identifier") or entry.get("name")),
        )
        yield from _relations(source_names, columns, SchemaOrigin.DOCUMENTED, source)


def is_dbt_properties(data: object) -> bool:
    return isinstance(data, Mapping) and any(
        isinstance(data.get(key), list) for key in ("models", "sources", "seeds", "snapshots")
    )


def dbt_properties_relations(data: Mapping[str, Any], source: str) -> list[RelationSchema]:
    """Relations documented in a dbt properties (``schema.yml``) file."""
    relations: list[RelationSchema] = []
    for key in ("models", "seeds", "snapshots"):
        for model in _mappings(data.get(key)):
            alias = (model.get("config") or {}).get("alias") if isinstance(model.get("config"), Mapping) else None
            columns = _documented_columns(model.get("columns"))
            relations.extend(_relations((model.get("name"), alias), columns, SchemaOrigin.DOCUMENTED, source))
    for source_entry in _mappings(data.get("sources")):
        source_name, schema = source_entry.get("name"), source_entry.get("schema") or source_entry.get("name")
        for table in _mappings(source_entry.get("tables")):
            columns = _documented_columns(table.get("columns"))
            names = (
                _join(source_name, table.get("name")),
                _join(source_entry.get("database"), schema, table.get("identifier") or table.get("name")),
            )
            relations.extend(_relations(names, columns, SchemaOrigin.DOCUMENTED, source))
    return relations


def _documented_columns(columns: object) -> tuple[str, ...]:
    if isinstance(columns, Mapping):  # manifest.json: {name: {...}}
        return tuple(str(name) for name in columns)
    if not isinstance(columns, list):
        return ()
    names = (c.get("name") if isinstance(c, Mapping) else c for c in columns)
    return tuple(str(name) for name in names if isinstance(name, str | int) and str(name))


def mapping_relations(data: object, source: str, origin: SchemaOrigin = SchemaOrigin.DECLARED) -> list[RelationSchema]:
    """Relations of a plain mapping document (see module docstring for the accepted shapes)."""
    if isinstance(data, Mapping) and isinstance(data.get("tables"), Mapping | list):
        data = data["tables"]
    if isinstance(data, list):  # [{name: t, columns: [...]}, ...]
        return [
            RelationSchema(str(item["name"]), _documented_columns(item.get("columns")), origin, source)
            for item in _mappings(data)
            if item.get("name")
        ]
    if not isinstance(data, Mapping):
        raise SchemaFormatError("expected a mapping of tables to columns")
    return list(_walk_mapping(data, (), origin, source))


def _walk_mapping(
    data: Mapping[str, Any], prefix: tuple[str, ...], origin: SchemaOrigin, source: str
) -> Iterator[RelationSchema]:
    for key, value in data.items():
        name = (*prefix, str(key))
        if isinstance(value, list):
            yield RelationSchema(".".join(name), _documented_columns(value), origin, source)
        elif isinstance(value, Mapping) and value and all(_is_type(v) for v in value.values()):
            yield RelationSchema(".".join(name), tuple(str(column) for column in value), origin, source)
        elif isinstance(value, Mapping) and len(name) < 4:
            yield from _walk_mapping(value, name, origin, source)


def _is_type(value: object) -> bool:
    """A column's type in ``{column: type}`` (as opposed to a nested table or namespace)."""
    return value is None or isinstance(value, str | int | float | bool)


def information_schema_relations(text: str, source: str) -> list[RelationSchema]:
    """Relations of an ``information_schema.columns`` CSV export."""
    reader = csv.DictReader(io.StringIO(text))
    fields = {name.strip().lower(): name for name in reader.fieldnames or ()}
    if "table_name" not in fields or "column_name" not in fields:
        raise SchemaFormatError("CSV needs table_name and column_name columns")
    columns: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for row_number, row in enumerate(reader):
        parts = [row.get(fields[key], "") for key in _INFO_SCHEMA_TABLE if key in fields]
        name = _join(*parts)
        column = (row.get(fields["column_name"]) or "").strip()
        if name and column:
            position = _int(row.get(fields.get("ordinal_position", ""), ""), default=row_number)
            columns[name].append((position, column))
    return [
        RelationSchema(name, tuple(c for _, c in sorted(values)), SchemaOrigin.DECLARED, source)
        for name, values in columns.items()
    ]


def csv_header_relation(name: str, text: str, source: str) -> RelationSchema | None:
    """The header row of a CSV file as a relation (dbt seeds)."""
    first = next(csv.reader(io.StringIO(text.split("\n", 1)[0])), [])
    columns = tuple(c.strip() for c in first if c.strip())
    return RelationSchema(name, columns, SchemaOrigin.DECLARED, source) if columns else None


# ------------------------------------------------------------------ helpers
def _relations(
    names: Iterable[object], columns: tuple[str, ...], origin: SchemaOrigin, source: str
) -> Iterator[RelationSchema]:
    if not columns:
        return
    for name in dict.fromkeys(n for n in names if isinstance(n, str) and n):
        yield RelationSchema(name, columns, origin, source)


def _logical_name(unique_id: str) -> str | None:
    """``model.pkg.stg_trades`` -> ``stg_trades``; ``source.pkg.raw.trades`` -> ``raw.trades``."""
    parts = unique_id.split(".")
    if parts[0] == "source" and len(parts) >= 4:
        return ".".join(parts[-2:])
    if parts[0] in _DBT_TABLE_RESOURCES and len(parts) >= 3:
        is_version = len(parts) >= 4 and parts[-1][:1] == "v" and parts[-1][1:].isdigit()
        return parts[-2] if is_version else parts[-1]
    return None


def _join(*parts: object) -> str | None:
    values = [str(p).strip() for p in parts if p is not None and str(p).strip()]
    return ".".join(values) if values else None


def _mappings(value: object) -> list[Mapping[str, Any]]:
    return [item for item in value if isinstance(item, Mapping)] if isinstance(value, list) else []


def _int(value: object, *, default: int) -> int:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return default
