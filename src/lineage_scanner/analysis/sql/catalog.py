"""Known table schemas, used to make SQL column lineage schema-aware.

Without schemas, ``SELECT *`` cannot be expanded and unqualified columns of
multi-table queries cannot be attributed. The catalog is filled before
extraction (DDL, dbt artifacts and properties files, explicit schema files -
see :mod:`lineage_scanner.schemas`) and handed to every SQL analyzer.

Name lookup is forgiving because the same relation is written differently
across a code base: an exact (normalised) match wins, otherwise a *unique*
suffix match is accepted (``trades`` -> ``raw.trades``, ``prod.raw.trades`` ->
``raw.trades``). Ambiguous names resolve to nothing rather than to a guess.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import IntEnum
from typing import Final, Protocol

from lineage_scanner.domain.naming import normalize_table_name

PLACEHOLDER: Final = "__lineage_scanner__"
"""Stand-in catalog/database part, giving sqlglot schemas the uniform nesting depth it requires."""
_DEPTH: Final = 3


class SchemaOrigin(IntEnum):
    """How trustworthy a schema is; a higher origin replaces a lower one for the same relation."""

    DOCUMENTED = 1
    """dbt properties YAML - documentation, frequently partial."""
    INFERRED = 2
    """Output columns of a CTAS / view / dbt model, derived from its query."""
    DECLARED = 3
    """A DDL column list or a user-supplied schema file."""
    CATALOG = 4
    """Warehouse metadata (dbt ``catalog.json``)."""


@dataclass(frozen=True, slots=True)
class RelationSchema:
    """The ordered column names of one relation."""

    name: str
    columns: tuple[str, ...]
    origin: SchemaOrigin = SchemaOrigin.DECLARED
    source: str = ""


class SchemaLookup(Protocol):
    """What SQL analysis needs from a catalog."""

    def lookup(self, name: str) -> RelationSchema | None: ...


class _Index:
    """Name index shared by the immutable catalog and its builder."""

    __slots__ = ("by_last", "relations")

    def __init__(self) -> None:
        self.relations: dict[str, RelationSchema] = {}
        self.by_last: dict[str, list[str]] = defaultdict(list)

    def add(self, relation: RelationSchema) -> bool:
        name = normalize_table_name(relation.name)
        columns = tuple(dict.fromkeys(c.strip().lower() for c in relation.columns if c and c.strip()))
        if not name or not columns:
            return False
        current = self.relations.get(name)
        if current is not None and current.origin >= relation.origin:
            return False
        if current is None:
            self.by_last[name.rsplit(".", 1)[-1]].append(name)
        self.relations[name] = replace(relation, name=name, columns=columns)
        return True

    def lookup(self, name: str) -> RelationSchema | None:
        key = normalize_table_name(name)
        exact = self.relations.get(key)
        if exact is not None or not key:
            return exact
        parts = key.split(".")
        matches = [
            candidate
            for candidate in self.by_last.get(parts[-1], ())
            if _suffix_compatible(candidate.split("."), parts)
        ]
        return self.relations[matches[0]] if len(matches) == 1 else None


class SchemaCatalog:
    """Immutable collection of :class:`RelationSchema` objects (picklable, shared with worker processes)."""

    __slots__ = ("_index",)

    def __init__(self, relations: Iterable[RelationSchema] = ()) -> None:
        self._index = _Index()
        for relation in relations:
            self._index.add(relation)

    @staticmethod
    def builder() -> SchemaCatalogBuilder:
        return SchemaCatalogBuilder()

    def lookup(self, name: str) -> RelationSchema | None:
        """Schema of ``name`` by exact, then unique-suffix match."""
        return self._index.lookup(name)

    def __len__(self) -> int:
        return len(self._index.relations)

    def __iter__(self) -> Iterator[RelationSchema]:
        return iter(sorted(self._index.relations.values(), key=lambda r: r.name))

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and self.lookup(name) is not None

    def __getstate__(self) -> tuple[RelationSchema, ...]:
        return tuple(self)

    def __setstate__(self, state: tuple[RelationSchema, ...]) -> None:
        self._index = _Index()
        for relation in state:
            self._index.add(relation)

    @property
    def fingerprint(self) -> str:
        """Stable digest of the content (part of incremental-scan cache keys)."""
        digest = hashlib.sha256()
        for relation in self:
            digest.update(f"{relation.name}\0{','.join(relation.columns)}\0{relation.origin}\n".encode())
        return digest.hexdigest()[:16]


class SchemaCatalogBuilder:
    """Mutable counterpart used while schemas are collected and derived relations resolved."""

    __slots__ = ("_index",)

    def __init__(self) -> None:
        self._index = _Index()

    def add(self, relation: RelationSchema) -> bool:
        """Add or upgrade a relation; ``False`` when a more trustworthy schema is already known."""
        return self._index.add(relation)

    def add_all(self, relations: Iterable[RelationSchema]) -> SchemaCatalogBuilder:
        for relation in relations:
            self._index.add(relation)
        return self

    def lookup(self, name: str) -> RelationSchema | None:
        return self._index.lookup(name)

    def build(self) -> SchemaCatalog:
        return SchemaCatalog(self._index.relations.values())


def sqlglot_mapping(
    catalog: SchemaLookup,
    references: Iterable[Sequence[str]],
    referenced_columns: Mapping[tuple[str, ...], Iterable[str]] | None = None,
) -> dict[str, dict[str, dict[str, dict[str, str]]]]:
    """A sqlglot ``MappingSchema`` dict for the tables a query references.

    ``references`` are table names as *written in the query* (``("raw", "trades")``). Keys keep that spelling
    so sqlglot matches them, padded with :data:`PLACEHOLDER` to a uniform depth of three - sqlglot rejects
    schemas mixing ``t`` and ``db.t``; :func:`qualify` must then be called with ``db``/``catalog`` set to the
    placeholder.

    ``referenced_columns`` (per reference) are appended to known schemas: a column the query qualifies with
    the table's alias exists even when the catalog's schema is partial (documentation), and sqlglot rejects
    columns a known schema lacks.
    """
    extra = referenced_columns or {}
    mapping: dict[str, dict[str, dict[str, dict[str, str]]]] = {}
    for parts in references:
        if not parts or len(parts) > _DEPTH:
            continue
        relation = catalog.lookup(".".join(parts))
        if relation is None:
            continue
        columns = dict.fromkeys((*relation.columns, *(c.lower() for c in extra.get(tuple(parts), ()))), "UNKNOWN")
        catalog_part, db_part, table_part = (PLACEHOLDER,) * (_DEPTH - len(parts)) + tuple(parts)
        mapping.setdefault(catalog_part, {}).setdefault(db_part, {})[table_part] = columns
    return mapping


def _suffix_compatible(left: list[str], right: list[str]) -> bool:
    shorter, longer = (left, right) if len(left) <= len(right) else (right, left)
    return longer[-len(shorter) :] == shorter
