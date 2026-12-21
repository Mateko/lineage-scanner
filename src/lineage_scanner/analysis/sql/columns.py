"""Column-level lineage of one query: DIRECT and INDIRECT, schema-aware.

The query is qualified once with sqlglot (using whatever the
:class:`~lineage_scanner.analysis.sql.catalog.SchemaLookup` knows, which is
what expands ``SELECT *``) and one scope tree serves three questions:

* **DIRECT** - which source columns does each output column's *value* come
  from (``IDENTITY`` / ``TRANSFORMATION`` / ``AGGREGATION``);
* **per-column INDIRECT** - which columns only decide *how* an output column is
  computed: ``CASE WHEN`` / ``IF`` conditions (``CONDITIONAL``) and window
  ``PARTITION BY`` / ``ORDER BY`` (``WINDOW``);
* **dataset-level INDIRECT** - columns of ``WHERE`` / ``HAVING`` / ``QUALIFY``
  (``FILTER``), ``JOIN ... ON`` (``JOIN``), ``GROUP BY`` and ``ORDER BY`` in
  every scope, including CTEs and filtering subqueries. These affect every
  output row and are reported with an empty target column (OpenLineage's
  ``dataset`` field).

Indirect positions are found by walking a column occurrence up to the select
expression of its scope, so they compose across CTEs: ``pos = SUM(f.sq)`` where
``f.sq = CASE WHEN side = 'B' THEN qty END`` makes ``side`` CONDITIONAL and
``qty`` an AGGREGATION input of ``pos``.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from itertools import pairwise
from typing import Final

from sqlglot import exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import SqlglotError
from sqlglot.lineage import Node, lineage, to_node
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope
from sqlglot.schema import Schema, ensure_schema

from lineage_scanner.analysis.sql.catalog import PLACEHOLDER, SchemaLookup, sqlglot_mapping
from lineage_scanner.domain.models import DATASET_LEVEL, TransformationType
from lineage_scanner.domain.naming import normalize_table_name

_MAX_LINEAGE_DEPTH: Final = 64
_ALIAS_CLAUSES: Final = frozenset({"having", "qualify", "order"})
"""Clauses that may reference output aliases (``ORDER BY pnl``)."""
_CLAUSES: Final = (
    ("where", TransformationType.FILTER),
    ("having", TransformationType.FILTER),
    ("qualify", TransformationType.FILTER),
    ("group", TransformationType.GROUP_BY),
    ("order", TransformationType.SORT),
)
_NAVIGATION: Final = (exp.Lag, exp.Lead, exp.FirstValue, exp.LastValue, exp.NthValue)
"""Window functions sqlglot models as aggregates although they read a single value of another row."""
# sqlglot raises a wide range of internal errors on exotic input; lineage is best effort.
SQLGLOT_ERRORS: Final = (SqlglotError, ValueError, KeyError, TypeError, AttributeError, IndexError, RecursionError)


@dataclass(frozen=True, slots=True)
class SqlColumnLineage:
    """``target_table.target_column`` depends on ``source_table.source_column``.

    ``target_column`` is empty for dataset-level (``FILTER`` / ``JOIN`` / ``GROUP_BY`` / ``SORT``) dependencies.
    """

    target_table: str
    target_column: str
    source_table: str
    source_column: str
    transformation: TransformationType


@dataclass(frozen=True, slots=True)
class QueryColumns:
    """Column lineage of a query plus its output columns.

    ``output_columns`` is ``None`` when the projection list could not be fully resolved (a ``*`` over a table
    of unknown schema) - callers must not treat a partial list as a schema.
    """

    lineage: tuple[SqlColumnLineage, ...] = ()
    output_columns: tuple[str, ...] | None = None


class _EmptySchema:
    def lookup(self, name: str) -> None:
        return None


class ColumnLineageResolver:
    """Computes :class:`QueryColumns` for queries, consulting a schema catalog."""

    def __init__(self, catalog: SchemaLookup | None = None) -> None:
        self._catalog: SchemaLookup = catalog or _EmptySchema()

    def resolve(
        self, query: exp.Query, target: str, target_columns: Sequence[str] = (), dialect: DialectType = None
    ) -> QueryColumns:
        prepared = self._prepare(query, dialect)
        if prepared is None:
            return QueryColumns()
        qualified, scope, schema = prepared
        try:
            nodes = lineage(None, qualified, schema=schema, dialect=dialect, scope=scope, trim_selects=False)
        except SQLGLOT_ERRORS:
            return QueryColumns(output_columns=_output_columns(qualified))
        result: list[SqlColumnLineage] = []
        for index, projection in enumerate(qualified.selects):
            node = nodes.get(projection.alias_or_name)
            if node is None or _is_star(projection):
                continue
            column = target_columns[index] if index < len(target_columns) else projection.alias_or_name
            for leaf, path in _leaf_paths(node):
                source = _base_column(leaf)
                if source is not None:
                    result.append(SqlColumnLineage(target, column.lower(), *source, _classify(path)))
        for source_table, source_column, kind in _Clauses(scope, dialect, schema).origins():
            result.append(SqlColumnLineage(target, DATASET_LEVEL, source_table, source_column, kind))
        named = (c for c in result if c.source_column)  # `!= ""`: an empty string to BigQuery, a name to others
        return QueryColumns(tuple(dict.fromkeys(named)), _output_columns(qualified))

    def output_columns(self, query: exp.Query, dialect: DialectType = None) -> tuple[str, ...] | None:
        """Projection names after ``*`` expansion, or ``None`` when they cannot be determined."""
        prepared = self._prepare(query, dialect)
        return _output_columns(prepared[0]) if prepared is not None else None

    # ------------------------------------------------------------ qualification
    def _prepare(self, query: exp.Query, dialect: DialectType) -> tuple[exp.Query, Scope, Schema] | None:
        tables = [t for t in query.find_all(exp.Table) if isinstance(t.this, exp.Identifier)]
        references = [_parts(t) for t in tables]
        mapping: dict[str, object] = dict(sqlglot_mapping(self._catalog, references, _qualified_columns(query, tables)))
        # Last resort without schemas: sqlglot can still fail on inconsistent ones (e.g. ambiguous columns).
        for candidate in [mapping, {}] if mapping else [{}]:
            try:
                schema = ensure_schema(candidate, dialect=dialect)
            except SQLGLOT_ERRORS:
                continue
            prepared = self._qualify(query, schema, dialect)
            if prepared is not None:
                return prepared
        return None

    @staticmethod
    def _qualify(query: exp.Query, schema: Schema, dialect: DialectType) -> tuple[exp.Query, Scope, Schema] | None:
        for prepare, expand_alias_refs in _ATTEMPTS:
            try:
                qualified = qualify(
                    prepare(query.copy()),
                    dialect=dialect,
                    schema=schema,
                    db=PLACEHOLDER,
                    catalog=PLACEHOLDER,
                    validate_qualify_columns=False,
                    expand_alias_refs=expand_alias_refs,
                    identify=False,
                )
                scope = build_scope(qualified)
            except SQLGLOT_ERRORS:
                continue
            if scope is not None and isinstance(qualified, exp.Query):
                return qualified, scope, schema
        return None


class _Clauses:
    """Dataset-level INDIRECT inputs: filter, join, group-by and sort columns of every scope."""

    def __init__(self, root: Scope, dialect: DialectType, schema: Schema) -> None:
        self._root = root
        self._dialect = dialect
        self._schema = schema

    def origins(self) -> Iterator[tuple[str, str, TransformationType]]:
        for scope in self._root.traverse():
            select = scope.expression
            if not isinstance(select, exp.Select):
                continue
            clauses: list[tuple[exp.Expr | None, TransformationType, str]] = [
                (select.args.get(key), kind, key) for key, kind in _CLAUSES
            ]
            clauses += [(j.args.get("on"), TransformationType.JOIN, "on") for j in select.args.get("joins") or ()]
            for clause, kind, key in clauses:
                for column in _own_columns(clause, select):
                    origins = self._origins_of(column, scope, aliases=key in _ALIAS_CLAUSES)
                    yield from ((table, name, kind) for table, name in origins)
            enclosing = _enclosing_clause(select) if scope.is_subquery else None
            if enclosing is not None:
                for projection in select.selects:
                    for column in _own_columns(projection, select):
                        yield from ((table, name, enclosing) for table, name in self._origins_of(column, scope))

    def _origins_of(self, column: exp.Column, scope: Scope, *, aliases: bool = False) -> list[tuple[str, str]]:
        if not column.table:
            # sqlglot leaves columns unqualified when they name an output alias, or when the scope reads a
            # single source and qualification would be redundant.
            traced = self._trace(column.name, scope) if aliases else []
            selected = list(scope.selected_sources.values())
            if traced or len(selected) != 1:
                return traced
            _, only = selected[0]
            return self._from_source(column.name, only)
        return self._from_source(column.name, _find_source(scope, column.table))

    def _from_source(self, column: str, source: object) -> list[tuple[str, str]]:
        if isinstance(source, exp.Table):
            name = table_name(source)
            return [(name, column.lower())] if name else []
        if isinstance(source, Scope):
            return self._trace(column, source)
        return []

    def _trace(self, column: str, scope: Scope) -> list[tuple[str, str]]:
        query = scope.expression
        if not isinstance(query, exp.Query) or all(select.alias_or_name != column for select in query.selects):
            return []
        try:
            node = to_node(column, scope, self._dialect, schema=self._schema, trim_selects=False)
        except SQLGLOT_ERRORS:
            return []
        return [source for leaf, _ in _leaf_paths(node) if (source := _base_column(leaf)) is not None]


# ---------------------------------------------------------------- classification
def _classify(path: tuple[Node, ...]) -> TransformationType:
    """Classify one output-column -> source-column path (output first)."""
    for parent, child in pairwise(path):
        indirect = _indirect_position(parent.expression, child.name)
        if indirect is not None:
            return indirect
    result = TransformationType.IDENTITY
    for node in path[:-1]:
        expression = node.expression
        inner = expression.this if isinstance(expression, exp.Alias) else expression
        if isinstance(inner, exp.Column | exp.Table | exp.Subquery | exp.Query):
            continue
        if isinstance(inner, exp.Expr) and any(
            not isinstance(function, _NAVIGATION) for function in inner.find_all(exp.AggFunc)
        ):
            return TransformationType.AGGREGATION
        result = TransformationType.TRANSFORMATION
    return result


def _indirect_position(expression: exp.Expr, reference: str) -> TransformationType | None:
    """INDIRECT subtype when *every* occurrence of ``reference`` in ``expression`` is a condition/window key."""
    if isinstance(expression, exp.Table | exp.Query | exp.Subquery):
        return None
    occurrences = [c for c in expression.find_all(exp.Column) if _references(c, reference)]
    kinds = [_occurrence_kind(c, expression) for c in occurrences]
    if not kinds or any(kind is None for kind in kinds):
        return None
    return kinds[0]


def _occurrence_kind(column: exp.Expr, root: exp.Expr) -> TransformationType | None:
    node = column
    while node is not root and node.parent is not None:
        parent, key = node.parent, node.arg_key
        if isinstance(parent, exp.Window) and key in {"partition_by", "order"}:
            return TransformationType.WINDOW
        if (isinstance(parent, exp.If | exp.Case) and key == "this") or (
            isinstance(parent, exp.Filter) and key == "expression"
        ):
            return TransformationType.CONDITIONAL
        node = parent
    return None


def _references(column: exp.Column, reference: str) -> bool:
    """Does ``column`` refer to the lineage node named ``reference`` (``alias.column``)?

    Unqualified occurrences match by name: sqlglot only leaves columns unqualified in single-source scopes,
    and ``lineage()`` qualifies just the occurrence it followed.
    """
    table, _, name = reference.lower().rpartition(".")
    if column.name.lower() != name:
        return False
    return not table or not column.table or column.table.lower() == table.rsplit(".", 1)[-1]


def _enclosing_clause(select: exp.Select) -> TransformationType | None:
    """The clause of the enclosing query a subquery sits in (``WHERE x IN (SELECT ...)`` -> FILTER)."""
    node: exp.Expr = select
    while node.parent is not None:
        parent = node.parent
        if isinstance(parent, exp.Select):
            return None
        if isinstance(parent, exp.Where | exp.Having | exp.Qualify):
            return TransformationType.FILTER
        if isinstance(parent, exp.Join) and node.arg_key == "on":
            return TransformationType.JOIN
        if isinstance(parent, exp.Group):
            return TransformationType.GROUP_BY
        if isinstance(parent, exp.Order):
            return TransformationType.SORT
        node = parent
    return None


# --------------------------------------------------------------------- helpers
def table_name(table: exp.Table) -> str | None:
    """Canonical name of a table reference, without the qualification placeholder."""
    if not isinstance(table.this, exp.Identifier):
        return None
    parts = []
    for part in table.parts:
        if not isinstance(part, exp.Identifier):
            return None
        if part.name.lower() == PLACEHOLDER:
            continue
        parts.append(f'"{part.name}"' if part.args.get("quoted") else part.name)
    name = normalize_table_name(".".join(parts))
    return name or None


def _base_column(leaf: Node) -> tuple[str, str] | None:
    if not isinstance(leaf.expression, exp.Table):
        return None
    name = table_name(leaf.expression)
    return (name, leaf.name.rsplit(".", 1)[-1].lower()) if name else None


def _leaf_paths(root: Node) -> Iterator[tuple[Node, tuple[Node, ...]]]:
    stack: list[tuple[Node, tuple[Node, ...]]] = [(root, (root,))]
    while stack:
        current, path = stack.pop()
        if not current.downstream:
            yield current, path
        elif len(path) < _MAX_LINEAGE_DEPTH:
            # sqlglot collects them in a set: without an order of ours, each run would list columns in another one.
            children = sorted(current.downstream, key=lambda child: child.name, reverse=True)
            stack.extend((child, (*path, child)) for child in children)


def _own_columns(clause: exp.Expr | None, select: exp.Select) -> Iterable[exp.Column]:
    """Columns of ``clause`` that belong to ``select`` itself (not to nested subqueries)."""
    if clause is None:
        return ()
    return [c for c in clause.find_all(exp.Column) if c.find_ancestor(exp.Select) is select]


def _find_source(scope: Scope, name: str) -> exp.Table | Scope | None:
    current: Scope | None = scope
    while current is not None:  # correlated references resolve in enclosing scopes
        source = current.sources.get(name)
        if isinstance(source, exp.Table | Scope):
            return source
        current = current.parent
    return None


def _output_columns(query: exp.Query) -> tuple[str, ...] | None:
    if any(_is_star(projection) for projection in query.selects):
        return None
    names = tuple(projection.alias_or_name.lower() for projection in query.selects)
    return names if all(names) else None


def _is_star(projection: exp.Expr) -> bool:
    return isinstance(projection, exp.Star) or (isinstance(projection, exp.Column) and projection.is_star)


def _parts(table: exp.Table) -> tuple[str, ...]:
    return tuple(part.name for part in table.parts if isinstance(part, exp.Identifier))


def _qualified_columns(query: exp.Query, tables: list[exp.Table]) -> dict[tuple[str, ...], list[str]]:
    """Columns the query qualifies with a table's alias (``f.code`` -> ``oms.fills: {code}``)."""
    by_alias: dict[str, tuple[str, ...]] = {}
    for table in tables:
        by_alias.setdefault(table.alias_or_name.lower(), _parts(table))
    columns: dict[tuple[str, ...], dict[str, None]] = {}  # in the order of the query
    for column in query.find_all(exp.Column):
        parts = by_alias.get(column.table.lower()) if column.table else None
        if parts is not None and not column.is_star:
            columns.setdefault(parts, {})[column.name] = None
    return {parts: list(names) for parts, names in columns.items()}


def _as_is(query: exp.Query) -> exp.Query:
    return query


def _qualify_innermost(query: exp.Query) -> exp.Query:
    """Fallback for correlated subqueries over tables of unknown schema.

    sqlglot refuses to guess whether ``v`` in ``WHERE x IN (SELECT v FROM venues)`` belongs to ``venues`` or
    to the outer query. SQL resolves names innermost-first, so for subqueries reading a single table we
    attribute their unqualified columns to that table.
    """
    for select in list(query.find_all(exp.Select)):
        if select is query or select.args.get("joins"):
            continue
        from_ = select.args.get("from_")
        source = from_.this if isinstance(from_, exp.From) else None
        if not isinstance(source, exp.Table):
            continue
        qualifier = exp.to_identifier(source.alias_or_name)
        for column in _own_columns(select, select):
            if not column.table:
                column.set("table", qualifier.copy())
    return query


# Increasingly lenient qualification: sqlglot raises rather than guess on ambiguous names without schemas
# (correlated subqueries, ``HAVING q`` where ``q`` is both an alias and a source column).
_ATTEMPTS: Final = ((_as_is, True), (_qualify_innermost, True), (_qualify_innermost, False))
