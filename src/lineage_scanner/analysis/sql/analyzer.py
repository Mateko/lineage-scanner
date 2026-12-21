"""SQL lineage analysis built on sqlglot.

For each statement the analyzer determines source tables, target tables,
external locations (files / stages / object-store URIs used by ``COPY``,
``read_parquet()`` ...) and - for ``INSERT ... SELECT``, ``CREATE ... AS``,
views, ``MERGE``, ``UPDATE`` and ``SELECT ... INTO`` - DIRECT and INDIRECT
column level lineage (see :mod:`lineage_scanner.analysis.sql.columns`), expanded
with known table schemas when a :class:`SchemaCatalog` is supplied.

Statements sqlglot cannot parse fall back to a conservative regex extractor so
that a single exotic statement never hides the rest of a file.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Final

import sqlglot
from sqlglot import TokenType, exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import ErrorLevel

from lineage_scanner.analysis.sql.catalog import SchemaLookup
from lineage_scanner.analysis.sql.columns import SQLGLOT_ERRORS, ColumnLineageResolver, SqlColumnLineage, table_name
from lineage_scanner.analysis.sql.templating import TemplateInfo, render_template
from lineage_scanner.domain.models import SchemaField
from lineage_scanner.domain.naming import normalize_table_name

logging.getLogger("sqlglot").setLevel(logging.ERROR)

DEFAULT_FALLBACK_DIALECTS: Final[tuple[str | None, ...]] = (
    None, "postgres", "snowflake", "bigquery", "tsql", "spark", "mysql", "oracle", "duckdb",
)  # fmt: skip
_PSEUDO_TABLES: Final = frozenset({"dual", "sysdummy1", "information_schema"})
_CATALOG_SCHEMAS: Final = frozenset({"information_schema", "pg_catalog", "performance_schema", "sys", "mysql"})
_CATALOG_TABLES: Final = re.compile(r"^(?:pg_\w+|sqlite_(?:master|schema|sequence|temp_master)|dual)$")
_IDENT: Final = r"(?:[\w$#@{}]+|\"[^\"]+\"|`[^`]+`|\[[^\]]+\])"
_QUALIFIED: Final = rf"{_IDENT}(?:\s*\.\s*{_IDENT}){{0,3}}"
_FALLBACK_SOURCE: Final = re.compile(rf"\b(?:from|join|using)\s+(?P<name>{_QUALIFIED})", re.IGNORECASE)
_FALLBACK_TARGET: Final = re.compile(
    r"\b(?:insert\s+(?:overwrite\s+)?(?:into\s+)?(?:table\s+)?|update\s+|merge\s+into\s+"
    r"|delete\s+from\s+|truncate\s+(?:table\s+)?|create\s+(?:or\s+replace\s+)?"
    r"(?:(?:global|local|temp|temporary|transient|external|materialized|secure|dynamic)\s+)*"
    r"(?:table|view)\s+(?:if\s+not\s+exists\s+)?)"
    rf"(?P<name>{_QUALIFIED})",
    re.IGNORECASE,
)
_FALLBACK_CTE: Final = re.compile(r"(?:\bwith\b|,)\s*(?P<name>\w+)\s+as\s*\(", re.IGNORECASE)
_KEYWORDS: Final = frozenset(
    {"select", "where", "set", "values", "lateral", "unnest", "table", "only", "the", "a", "an"}
)
_READER: Final = "<read>"
"""The pseudo target whose column lineage names what a statement only reads."""
_DATA_STATEMENTS: Final = frozenset(
    {"INSERT", "INSERT_OVERWRITE", "MERGE", "UPDATE", "DELETE", "COPY", "TRUNCATE", "SELECT_INTO"}
)
_MAX_EVIDENCE: Final = 500

__all__ = ["RelationDefinition", "SqlAnalysis", "SqlAnalyzer", "SqlColumnLineage", "SqlStatementLineage"]


@dataclass(frozen=True, slots=True)
class SqlStatementLineage:
    statement_type: str
    line: int
    sources: tuple[str, ...] = ()
    targets: tuple[str, ...] = ()
    external_sources: tuple[str, ...] = ()
    external_targets: tuple[str, ...] = ()
    columns: tuple[SqlColumnLineage, ...] = ()
    target_columns: tuple[str, ...] = ()
    parsed: bool = True
    text: str = ""
    output_columns: tuple[str, ...] | None = None
    """Columns the statement's query produces (``*`` expanded); ``None`` when unknown."""
    written_columns: tuple[str, ...] = ()
    """Columns of the target the statement sets: the column list of an ``INSERT``, the ``SET`` of an ``UPDATE``
    (constants too), what a ``MERGE`` sets or inserts, the columns a ``CREATE ... AS`` defines."""
    read_columns: tuple[tuple[str, str], ...] = ()
    """``(table, column)`` pairs the statement reads: what a query selects, joins, filters, groups and sorts by,
    and the condition of an ``UPDATE`` / ``DELETE`` (columns of its target too)."""

    @property
    def writes_data(self) -> bool:
        """``False`` for pure DDL (``DROP``, ``ALTER``, ``CREATE TABLE (...)``)."""
        return self.statement_type in _DATA_STATEMENTS or bool(
            self.statement_type.startswith("CREATE") and (self.sources or self.external_sources)
        )


@dataclass(frozen=True, slots=True)
class SqlAnalysis:
    statements: tuple[SqlStatementLineage, ...]
    template: TemplateInfo
    errors: tuple[str, ...] = field(default=())

    @property
    def sources(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(s for st in self.statements for s in st.sources))

    @property
    def targets(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(t for st in self.statements for t in st.targets))


@dataclass(frozen=True, slots=True)
class RelationDefinition:
    """A ``CREATE TABLE/VIEW`` found in SQL: declared columns and/or the query that defines it."""

    name: str
    columns: tuple[str, ...] = ()
    query: exp.Query | None = None
    dialect: str | None = None
    dependencies: tuple[str, ...] = ()
    fields: tuple[SchemaField, ...] = ()
    """Types, ``NOT NULL``, primary keys and comments of the declared columns."""


class SqlAnalyzer:
    """Extracts table- and column-level lineage from SQL text."""

    def __init__(
        self,
        dialect: str | None = None,
        *,
        column_lineage: bool = True,
        catalog: SchemaLookup | None = None,
        fallback_dialects: Sequence[str | None] = DEFAULT_FALLBACK_DIALECTS,
        max_statement_chars: int = 200_000,
    ) -> None:
        self._dialect = dialect
        self._dialects = tuple(dict.fromkeys((dialect, *fallback_dialects)))
        self._column_lineage = column_lineage
        self._catalog = catalog
        self._columns = ColumnLineageResolver(catalog)
        self._max_chars = max_statement_chars

    @property
    def dialect(self) -> str | None:
        return self._dialect

    def preferring(self, dialect: str | None) -> SqlAnalyzer:
        """A copy that tries ``dialect`` first (SQL whose engine is known: a BigQuery view, an Athena query)."""
        if dialect is None or dialect == self._dialect:
            return self
        return SqlAnalyzer(
            dialect,
            column_lineage=self._column_lineage,
            catalog=self._catalog,
            fallback_dialects=self._dialects,
            max_statement_chars=self._max_chars,
        )

    def with_catalog(self, catalog: SchemaLookup | None) -> SqlAnalyzer:
        """A copy of this analyzer that resolves columns against ``catalog``."""
        return SqlAnalyzer(
            self._dialect,
            column_lineage=self._column_lineage,
            catalog=catalog,
            fallback_dialects=self._dialects[1:],
            max_statement_chars=self._max_chars,
        )

    def definitions(self, sql: str) -> list[RelationDefinition]:
        """``CREATE TABLE/VIEW`` statements of ``sql`` (used to collect schemas before scanning)."""
        definitions: list[RelationDefinition] = []
        for text, _ in self._split(render_template(sql).sql):
            if not text.strip() or len(text) > self._max_chars:
                continue
            parsed = self._parse(text)
            if parsed is None or not isinstance(parsed[0], exp.Create):
                continue
            expression, dialect = parsed
            shape = _StatementShape.of(expression)
            name = table_name(shape.target_nodes[0]) if shape is not None and shape.target_nodes else None
            if shape is None or name is None:
                continue
            query = shape.queries[0] if shape.queries else None
            fields = _declared_fields(expression, dialect) if isinstance(expression, exp.Create) else ()
            definitions.append(
                RelationDefinition(name, shape.target_columns, query, dialect, _dependencies(query), fields)
            )
        return definitions

    def query_definition(self, name: str, sql: str) -> RelationDefinition | None:
        """``name`` defined by the (last) query of ``sql`` - a dbt model - when ``sql`` only holds SELECTs."""
        queries = self._queries(sql)
        if not queries or queries[-1] is None:
            return None
        query, dialect = queries[-1]
        return RelationDefinition(name, (), query, dialect, _dependencies(query))

    def is_query_only(self, sql: str) -> bool:
        """``True`` when every data statement of ``sql`` is a plain ``SELECT`` (cheap: no lineage computed)."""
        return bool(self._queries(sql))

    def _queries(self, sql: str) -> list[tuple[exp.Query, str | None] | None] | None:
        """Parsed SELECTs of ``sql`` (``None`` items: SELECTs sqlglot cannot parse); ``None`` if not query-only."""
        queries: list[tuple[exp.Query, str | None] | None] = []
        for text, _ in self._split(render_template(sql).sql):
            if not text.strip():
                continue
            parsed = self._parse(text) if len(text) <= self._max_chars else None
            if parsed is None:
                if text.strip().split(None, 1)[0].upper() not in {"SELECT", "WITH"}:
                    return None
                queries.append(None)
                continue
            shape = _StatementShape.of(parsed[0])
            if shape is None:
                continue  # USE / SET / GRANT ... carry no data
            if shape.statement_type != "SELECT" or not isinstance(parsed[0], exp.Query):
                return None
            queries.append((parsed[0], parsed[1]))
        return queries or None

    def output_columns(self, query: exp.Query, dialect: str | None = None) -> tuple[str, ...] | None:
        """Projection names of ``query`` with ``*`` expanded from the catalog (``None`` if unresolvable)."""
        return self._columns.output_columns(query, dialect)

    def analyze(self, sql: str) -> SqlAnalysis:
        template = render_template(sql)
        statements: list[SqlStatementLineage] = []
        errors: list[str] = []
        for text, line in self._split(template.sql):
            if not text.strip():
                continue
            statement = self._analyze_statement(text, line)
            if statement is None:
                continue
            if not statement.parsed:
                errors.append(f"line {line}: could not parse statement, used heuristic fallback")
            statements.append(statement)
        return SqlAnalysis(tuple(statements), template, tuple(errors))

    # -------------------------------------------------------------- parsing
    def _split(self, sql: str) -> list[tuple[str, int]]:
        """Split into statements, keeping the 1-based start line of each."""
        try:
            tokens = Dialect.get_or_raise(self._dialect).tokenize(sql)
        except SQLGLOT_ERRORS:
            return _naive_split(sql)
        chunks: list[tuple[str, int]] = []
        start: int | None = None
        start_line = 1
        end = 0
        for token in tokens:
            if token.token_type == TokenType.SEMICOLON:
                if start is not None:
                    chunks.append((sql[start : token.start], start_line))
                start = None
                continue
            if start is None:
                start, start_line = token.start, token.line
            end = token.end
        if start is not None:
            chunks.append((sql[start : end + 1], start_line))
        return chunks

    def _parse(self, text: str) -> tuple[exp.Expr, str | None] | None:
        for dialect in self._dialects:
            try:
                parsed = sqlglot.parse_one(text, read=dialect, error_level=ErrorLevel.RAISE)
            except SQLGLOT_ERRORS:  # text that only looks like SQL makes its parser fail in many ways
                continue
            if parsed is not None and not isinstance(parsed, exp.Command):
                return parsed, dialect
        return None

    def _analyze_statement(self, text: str, line: int) -> SqlStatementLineage | None:
        if len(text) > self._max_chars:
            return _fallback(text, line)
        parsed = self._parse(text)
        if parsed is None:
            return _fallback(text, line)
        expression, dialect = parsed
        return self._lineage(expression, dialect, text, line)

    # -------------------------------------------------------------- lineage
    def _lineage(self, expression: exp.Expr, dialect: str | None, text: str, line: int) -> SqlStatementLineage | None:
        shape = _StatementShape.of(expression)
        if shape is None:
            return None
        excluded = {id(node) for node in shape.target_nodes}
        cte_names = {cte.alias_or_name.lower() for cte in expression.find_all(exp.CTE)}
        sources: list[str] = []
        external_sources = list(shape.external_sources)
        for table in expression.find_all(exp.Table):
            if id(table) in excluded:
                continue
            if not isinstance(table.this, exp.Identifier):
                external_sources.extend(_literal_strings(table.this))
                continue
            name = table_name(table)
            if name and not (not table.db and name in cte_names) and not is_system_table(name):
                sources.append(name)
        targets = [name for node in shape.target_nodes if (name := table_name(node))]
        columns, output_columns = self._column_lineage_of(shape, targets, dialect)
        written = shape.written_columns or shape.target_columns or output_columns or ()
        return SqlStatementLineage(
            statement_type=shape.statement_type,
            line=line,
            sources=tuple(dict.fromkeys(s for s in sources if s not in targets or shape.self_reads)),
            targets=tuple(dict.fromkeys(targets)),
            external_sources=tuple(dict.fromkeys(external_sources)),
            external_targets=tuple(dict.fromkeys(shape.external_targets)),
            columns=columns,
            target_columns=shape.target_columns,
            text=text.strip()[:_MAX_EVIDENCE],
            output_columns=output_columns,
            written_columns=written,
            read_columns=self._read_columns(shape, columns, dialect),
        )

    def _read_columns(
        self, shape: _StatementShape, columns: tuple[SqlColumnLineage, ...], dialect: str | None
    ) -> tuple[tuple[str, str], ...]:
        """The columns the statement reads: of its column lineage, else of the query or condition it reads with."""
        found = [(c.source_table, c.source_column) for c in columns]
        if self._column_lineage:
            for query in shape.reading:
                resolved = self._columns.resolve(query, _READER, (), dialect)
                found.extend((c.source_table, c.source_column) for c in resolved.lineage)
        return tuple(dict.fromkeys((table, column) for table, column in found if table and column and column != "*"))

    def _column_lineage_of(
        self, shape: _StatementShape, targets: list[str], dialect: str | None
    ) -> tuple[tuple[SqlColumnLineage, ...], tuple[str, ...] | None]:
        if not self._column_lineage or not targets or not shape.queries:
            return (), None
        # Positional target columns (INSERT INTO t (a, b) SELECT ...) only apply to a single defining query;
        # synthetic MERGE/UPDATE queries already alias every projection with its target column.
        positional = shape.target_columns if len(shape.queries) == 1 and not shape.synthetic else ()
        columns: list[SqlColumnLineage] = []
        output_columns: tuple[str, ...] | None = None
        for query in shape.queries:
            resolved = self._columns.resolve(query, targets[0], positional, dialect)
            columns.extend(resolved.lineage)
            output_columns = resolved.output_columns
        return tuple(dict.fromkeys(columns)), (output_columns if not shape.synthetic else None)


@dataclass(frozen=True, slots=True)
class _StatementShape:
    """Statement-type specific view: what is written, from which query."""

    statement_type: str
    target_nodes: tuple[exp.Table, ...] = ()
    target_columns: tuple[str, ...] = ()
    queries: tuple[exp.Query, ...] = ()
    external_sources: tuple[str, ...] = ()
    external_targets: tuple[str, ...] = ()
    self_reads: bool = False
    synthetic: bool = False
    """``queries`` were synthesised from DML (MERGE/UPDATE) rather than written in the statement."""
    written_columns: tuple[str, ...] = ()
    """Target columns set by assignment (``UPDATE`` / ``MERGE``), constants too."""
    reading: tuple[exp.Query, ...] = ()
    """Queries whose columns the statement reads without writing them: a plain ``SELECT``, the condition of an
    ``UPDATE`` / ``DELETE`` (``SELECT 1 FROM <target> WHERE <condition>``)."""

    @classmethod
    def of(cls, node: exp.Expr) -> _StatementShape | None:
        if isinstance(node, exp.Insert):
            kind = "INSERT_OVERWRITE" if node.args.get("overwrite") else "INSERT"
            if isinstance(node.this, exp.Directory):
                return cls(kind, queries=_queries(node.expression), external_targets=_literal_strings(node.this))
            table, columns = _unwrap_schema(node.this)
            return cls(kind, _maybe(table), columns, _queries(node.expression), self_reads=True)
        if isinstance(node, exp.Create):
            kind = str(node.args.get("kind") or "TABLE").upper()
            if "TABLE" not in kind and "VIEW" not in kind:
                return None
            table, columns = _unwrap_schema(node.this)
            return cls(f"CREATE_{kind.replace(' ', '_')}", _maybe(table), columns, _queries(node.expression))
        if isinstance(node, exp.Merge):
            target = _as_table(node.this)
            return cls("MERGE", _maybe(target), queries=_merge_queries(node, target), synthetic=True,
                       written_columns=_merged_columns(node))  # fmt: skip
        if isinstance(node, exp.Update):
            target = _as_table(node.this)
            return cls("UPDATE", _maybe(target), queries=_update_queries(node, target), synthetic=True,
                       written_columns=_set_columns(node.expressions), reading=_condition(node, target))  # fmt: skip
        if isinstance(node, exp.Delete):
            target = _as_table(node.this)
            return cls("DELETE", _maybe(target), reading=_condition(node, target))
        if isinstance(node, exp.Copy):
            return cls._copy(node)
        if isinstance(node, exp.TruncateTable):
            return cls("TRUNCATE", tuple(t for t in node.expressions if isinstance(t, exp.Table)))
        if isinstance(node, exp.Drop | exp.Alter):
            kind = str(node.args.get("kind") or "").upper()
            if "TABLE" not in kind and "VIEW" not in kind:
                return None
            label = "DROP" if isinstance(node, exp.Drop) else "ALTER"
            return cls(label, _maybe(_as_table(node.this)))
        if isinstance(node, exp.Query):
            into = node.args.get("into")
            if isinstance(into, exp.Into):
                query = node.copy()
                query.set("into", None)
                return cls("SELECT_INTO", _maybe(_as_table(into.this)), queries=(query,))
            return cls("SELECT", reading=(node,))
        return None

    @classmethod
    def _copy(cls, node: exp.Copy) -> _StatementShape:
        files = node.args.get("files") or []
        locations = tuple(loc for f in files for loc in _locations(f))
        target = node.this
        if node.args.get("kind"):  # COPY <target> FROM <files>
            target_location = _locations(target)
            if target_location and not _is_identifier_table(target):
                return cls("COPY", external_targets=target_location)
            return cls("COPY", _maybe(_as_table(target)), external_sources=locations)
        return cls("COPY", external_sources=(), external_targets=locations)


def _unwrap_schema(node: exp.Expr | None) -> tuple[exp.Table | None, tuple[str, ...]]:
    if isinstance(node, exp.Schema):
        columns = tuple(col.name.lower() for col in node.expressions if isinstance(col, exp.Identifier | exp.ColumnDef))
        return _as_table(node.this), columns
    return _as_table(node), ()


def _as_table(node: exp.Expr | None) -> exp.Table | None:
    return node if isinstance(node, exp.Table) else None


def _maybe(table: exp.Table | None) -> tuple[exp.Table, ...]:
    return (table,) if table is not None else ()


def _is_identifier_table(node: exp.Expr | None) -> bool:
    return isinstance(node, exp.Table) and isinstance(node.this, exp.Identifier)


def _declared_fields(create: exp.Create, dialect: str | None) -> tuple[SchemaField, ...]:
    """The column definitions of ``CREATE TABLE t (...)``: type, nullability, primary key, comment."""
    schema = create.this
    if not isinstance(schema, exp.Schema):
        return ()
    keys = {
        identifier.name.lower()
        for key in schema.find_all(exp.PrimaryKey)
        for identifier in key.expressions
        if isinstance(identifier, exp.Identifier | exp.Column | exp.Ordered)
    }
    references = {
        identifier.name.lower(): _referred(key.args.get("reference"), index)
        for key in schema.find_all(exp.ForeignKey)
        for index, identifier in enumerate(key.expressions)
    }
    fields: list[SchemaField] = []
    for column in schema.expressions:
        if not isinstance(column, exp.ColumnDef) or not column.name:
            continue
        kind = column.args.get("kind")
        nullable: bool | None = None
        primary_key, description = column.name.lower() in keys, ""
        refers = references.get(column.name.lower(), "")
        for constraint in column.constraints:
            if isinstance(constraint.kind, exp.NotNullColumnConstraint):
                nullable = bool(constraint.kind.args.get("allow_null"))
            elif isinstance(constraint.kind, exp.PrimaryKeyColumnConstraint):
                primary_key = True
            elif isinstance(constraint.kind, exp.CommentColumnConstraint):
                description = constraint.kind.this.name
            elif isinstance(constraint.kind, exp.Reference):
                refers = _referred(constraint.kind)
        data_type = kind.sql(dialect=dialect) if isinstance(kind, exp.DataType) else ""
        nullable = False if primary_key else nullable
        fields.append(SchemaField(column.name, data_type, nullable, primary_key, description, refers))
    return tuple(fields)


def _referred(reference: exp.Expression | None, index: int = 0) -> str:
    """The column ``REFERENCES s.t (id)`` names, as ``s.t.id``; the table where it names none."""
    table = reference.find(exp.Table) if reference is not None else None
    name = table_name(table) if table is not None else None
    if not name or reference is None:
        return ""
    columns = reference.this.expressions if isinstance(reference.this, exp.Schema) else []
    return f"{name}.{columns[index].name}" if index < len(columns) else name


def _dependencies(query: exp.Query | None) -> tuple[str, ...]:
    if query is None:
        return ()
    return tuple(dict.fromkeys(name for table in query.find_all(exp.Table) if (name := table_name(table))))


def _queries(node: exp.Expr | None) -> tuple[exp.Query, ...]:
    return (node,) if isinstance(node, exp.Query) else ()


def _merge_queries(merge: exp.Merge, target: exp.Table | None) -> tuple[exp.Query, ...]:
    """One ``SELECT <value> AS <column> FROM <using> JOIN <target> ON <cond> [WHERE <when>]`` per WHEN branch.

    Re-expressing each branch as a query lets the regular column lineage handle MERGE: SET/VALUES expressions
    become DIRECT lineage, the ON condition JOIN lineage and ``WHEN ... AND <cond>`` FILTER lineage.
    """
    using, on, whens = merge.args.get("using"), merge.args.get("on"), merge.args.get("whens")
    if target is None or not isinstance(using, exp.Table | exp.Subquery) or not isinstance(whens, exp.Whens):
        return ()
    queries: list[exp.Query] = []
    for when in whens.expressions:
        then = when.args.get("then")
        if isinstance(then, exp.Update):
            projections = _assignments(then.expressions)
        elif (
            isinstance(then, exp.Insert) and isinstance(then.this, exp.Tuple) and isinstance(then.expression, exp.Tuple)
        ):
            projections = [
                exp.alias_(value.copy(), column.name)
                for column, value in zip(then.this.expressions, then.expression.expressions, strict=False)
                if isinstance(column, exp.Column | exp.Identifier)
            ]
        else:
            continue
        if not projections:
            continue
        query = exp.select(*projections).from_(using.copy()).join(target.copy(), on=on.copy() if on else None)
        condition = when.args.get("condition")
        queries.append(query.where(condition.copy()) if isinstance(condition, exp.Expr) else query)
    return tuple(queries)


def _update_queries(update: exp.Update, target: exp.Table | None) -> tuple[exp.Query, ...]:
    """``UPDATE t SET a = <expr> FROM s WHERE <cond>`` -> ``SELECT <expr> AS a FROM t, s WHERE <cond>``."""
    projections = _assignments(update.expressions)
    if target is None or not projections:
        return ()
    query = exp.select(*projections).from_(target.copy())
    from_ = update.args.get("from_")
    if isinstance(from_, exp.From):
        query = query.join(from_.this.copy())
    for join in update.args.get("joins") or ():
        query = query.join(join.copy())
    where = update.args.get("where")
    return (query.where(where.this.copy()) if isinstance(where, exp.Where) else query,)


def _condition(statement: exp.Update | exp.Delete, target: exp.Table | None) -> tuple[exp.Query, ...]:
    """``UPDATE`` / ``DELETE`` ``... WHERE <cond>`` -> ``SELECT 1 FROM <target>, <sources> WHERE <cond>``."""
    where = statement.args.get("where")
    if target is None or not isinstance(where, exp.Where):
        return ()
    query = exp.select("1").from_(target.copy())
    sources = [statement.args.get("from_"), statement.args.get("using")]
    for source in sources:
        if isinstance(source, exp.From):
            query = query.join(source.this.copy())
        elif isinstance(source, list):
            for table in source:
                query = query.join(table.copy())
    for join in statement.args.get("joins") or ():
        query = query.join(join.copy())
    return (query.where(where.this.copy()),)


def _set_columns(expressions: list[exp.Expr]) -> tuple[str, ...]:
    """The columns ``SET col = expr`` assigns, constants too."""
    return tuple(
        dict.fromkeys(
            a.this.name.lower() for a in expressions if isinstance(a, exp.EQ) and isinstance(a.this, exp.Column)
        )
    )


def _merged_columns(merge: exp.Merge) -> tuple[str, ...]:
    """The target columns the ``WHEN`` branches of a ``MERGE`` update or insert."""
    whens = merge.args.get("whens")
    columns: list[str] = []
    for when in whens.expressions if isinstance(whens, exp.Whens) else ():
        then = when.args.get("then")
        if isinstance(then, exp.Update):
            columns.extend(_set_columns(then.expressions))
        elif isinstance(then, exp.Insert) and isinstance(then.this, exp.Tuple):
            columns.extend(c.name.lower() for c in then.this.expressions if isinstance(c, exp.Column | exp.Identifier))
    return tuple(dict.fromkeys(columns))


def _assignments(expressions: list[exp.Expr]) -> list[exp.Expr]:
    """``SET col = expr`` pairs as ``expr AS col`` projections (constants carry no lineage and are skipped)."""
    projections: list[exp.Expr] = []
    for assignment in expressions:
        if not isinstance(assignment, exp.EQ) or not isinstance(assignment.this, exp.Column):
            continue
        value = assignment.expression
        if value.find(exp.Column) is not None:
            projections.append(exp.alias_(value.copy(), assignment.this.name))
    return projections


def _literal_strings(node: exp.Expr | None) -> tuple[str, ...]:
    if node is None:
        return ()
    return tuple(lit.name for lit in node.find_all(exp.Literal) if lit.is_string and lit.name)


def _locations(node: exp.Expr | None) -> tuple[str, ...]:
    """Locations referenced by COPY: literals, stages (``@stage/path``) or tables."""
    if node is None or isinstance(node, exp.Subquery | exp.Query):
        return ()
    if isinstance(node, exp.Literal):
        return (node.name,) if node.is_string else ()
    if isinstance(node, exp.Table):
        if isinstance(node.this, exp.Literal | exp.Var):
            return (node.this.name,)
        if isinstance(node.this, exp.Identifier) and node.name.startswith("@"):
            return (node.sql(),)
    return _literal_strings(node)


def _fallback(text: str, line: int) -> SqlStatementLineage | None:
    """Regex based extraction for statements sqlglot cannot handle."""
    ctes = {m.group("name").lower() for m in _FALLBACK_CTE.finditer(text)}
    targets = _names(_FALLBACK_TARGET.finditer(text), ctes)
    sources = [s for s in _names(_FALLBACK_SOURCE.finditer(text), ctes) if s not in targets]
    if not sources and not targets:
        return None
    first_word = text.strip().split(None, 1)[0].upper()
    statement_type = first_word if first_word.isalpha() else "UNKNOWN"
    if statement_type == "INSERT" and re.search(r"\binsert\s+overwrite\b", text, re.IGNORECASE):
        statement_type = "INSERT_OVERWRITE"
    return SqlStatementLineage(
        statement_type=statement_type,
        line=line,
        sources=tuple(sources),
        targets=tuple(targets),
        parsed=False,
        text=text.strip()[:_MAX_EVIDENCE],
    )


def _names(matches: Iterator[re.Match[str]], ctes: set[str]) -> list[str]:
    names: list[str] = []
    for match in matches:
        raw = re.sub(r"\s*\.\s*", ".", match.group("name"))
        name = normalize_table_name(raw)
        if name and name not in ctes and name not in _KEYWORDS and not is_system_table(name):
            names.append(name)
    return list(dict.fromkeys(names))


def is_system_table(name: str) -> bool:
    """A table of the database itself: its catalog (``information_schema.tables``, ``pg_type``) or a dummy."""
    parts = name.lower().split(".")
    table, schema = parts[-1], parts[-2] if len(parts) > 1 else ""
    if name.lower() in _PSEUDO_TABLES or schema in _CATALOG_SCHEMAS:
        return True
    return not schema and bool(_CATALOG_TABLES.match(table))


def _naive_split(sql: str) -> list[tuple[str, int]]:
    chunks: list[tuple[str, int]] = []
    line = 1
    for chunk in sql.split(";"):
        leading = len(chunk) - len(chunk.lstrip())
        chunks.append((chunk.strip(), line + chunk[:leading].count("\n")))
        line += chunk.count("\n")
    return chunks
