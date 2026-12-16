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
from lineage_scanner.domain.models import SchemaField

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
            yield from _relations((physical, _logical_name(str(unique_id))), columns, SchemaOrigin.CATALOG, source)


def _catalog_columns(columns: object) -> tuple[SchemaField, ...]:
    """Warehouse columns of a ``catalog.json`` entry, in table order, with their types and comments."""
    entries = _entries(columns)
    entries.sort(key=lambda c: _int(c.get("index"), default=1 << 30))
    return tuple(
        SchemaField(str(c["name"]), _text(c.get("type")), description=_text(c.get("comment")))
        for c in entries
        if c.get("name")
    )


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


def _documented_columns(columns: object) -> tuple[SchemaField, ...]:
    """Columns of dbt properties / ``manifest.json`` (``{name: {...}}``) or of a mapping file (names or objects).

    ``data_type`` (or ``type``), ``description``, ``nullable``, and dbt's ``not_null`` / ``primary_key``
    constraints and ``not_null`` tests are kept.
    """
    if not isinstance(columns, Mapping | list):
        return ()
    found: list[SchemaField] = []
    for entry in _entries(columns, plain=True):
        name = entry.get("name")
        if not isinstance(name, str | int) or not str(name):
            continue
        constraints = {_text(c.get("type")).lower() for c in _mappings(entry.get("constraints"))}
        tests = {_test_name(t) for key in ("data_tests", "tests") for t in _list(entry.get(key))}
        primary_key = "primary_key" in constraints
        nullable = entry.get("nullable")
        not_null = primary_key or "not_null" in constraints or "not_null" in tests or nullable is False
        found.append(SchemaField(
            str(name), _text(entry.get("data_type") or entry.get("type")),
            False if not_null else (True if nullable is True else None), primary_key, _text(entry.get("description")),
        ))  # fmt: skip
    return tuple(found)


def mapping_relations(data: object, source: str, origin: SchemaOrigin = SchemaOrigin.DECLARED) -> list[RelationSchema]:
    """Relations of a plain mapping document (see module docstring for the accepted shapes)."""
    if isinstance(data, Mapping) and isinstance(data.get("tables"), Mapping | list):
        data = data["tables"]
    if isinstance(data, list):  # [{name: t, columns: [...]}, ...]
        return [
            _relation(str(item["name"]), _documented_columns(item.get("columns")), origin, source)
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
            yield _relation(".".join(name), _documented_columns(value), origin, source)
        elif isinstance(value, Mapping) and value and all(_is_type(v) for v in value.values()):
            fields = tuple(SchemaField(str(column), _text(kind)) for column, kind in value.items())
            yield _relation(".".join(name), fields, origin, source)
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
    columns: dict[str, list[tuple[int, SchemaField]]] = defaultdict(list)

    def value(row: Mapping[str, str], *keys: str) -> str:
        return next((row.get(fields[key]) or "" for key in keys if key in fields), "").strip()

    for row_number, row in enumerate(reader):
        parts = [row.get(fields[key], "") for key in _INFO_SCHEMA_TABLE if key in fields]
        name = _join(*parts)
        column = value(row, "column_name")
        if name and column:
            position = _int(value(row, "ordinal_position"), default=row_number)
            nullable = {"yes": True, "no": False}.get(value(row, "is_nullable").lower())
            description = value(row, "column_comment", "comment", "description")
            columns[name].append((position, SchemaField(column, value(row, "data_type"), nullable, False, description)))
    return [
        _relation(name, tuple(f for _, f in sorted(values, key=lambda v: v[0])), SchemaOrigin.DECLARED, source)
        for name, values in columns.items()
    ]


def csv_header_relation(name: str, text: str, source: str) -> RelationSchema | None:
    """The header row of a CSV file as a relation (dbt seeds)."""
    first = next(csv.reader(io.StringIO(text.split("\n", 1)[0])), [])
    fields = tuple(SchemaField(c.strip()) for c in first if c.strip())
    return _relation(name, fields, SchemaOrigin.DECLARED, source) if fields else None


# ------------------------------------------------------------------ helpers
def _relations(
    names: Iterable[object], fields: tuple[SchemaField, ...], origin: SchemaOrigin, source: str
) -> Iterator[RelationSchema]:
    if not fields:
        return
    for name in dict.fromkeys(n for n in names if isinstance(n, str) and n):
        yield _relation(name, fields, origin, source)


def _relation(name: str, fields: tuple[SchemaField, ...], origin: SchemaOrigin, source: str) -> RelationSchema:
    return RelationSchema(name, tuple(f.name for f in fields), origin, source, fields)


def _entries(columns: object, *, plain: bool = False) -> list[Mapping[str, Any]]:
    """Column objects of ``{name: {...}}`` or ``[{name: ...}, ...]``; with ``plain``, also ``[name, ...]``."""
    if isinstance(columns, Mapping):
        return [{"name": key, **(value if isinstance(value, Mapping) else {})} for key, value in columns.items()]
    if not isinstance(columns, list):
        return []
    return [c if isinstance(c, Mapping) else {"name": c} for c in columns if isinstance(c, Mapping) or plain]


def _test_name(test: object) -> str:
    """``not_null`` of a dbt test written ``not_null`` or ``{not_null: {...}}``."""
    if isinstance(test, Mapping):
        return str(next(iter(test), ""))
    return str(test)


def _list(value: object) -> list[object]:
    return value if isinstance(value, list) else []


def _text(value: object) -> str:
    return "" if value is None or isinstance(value, Mapping | list) else str(value).strip()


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
