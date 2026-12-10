"""SQL lineage analysis built on sqlglot.

For each statement the analyzer determines source tables, target tables,
external locations (files / stages / object-store URIs used by ``COPY``,
``read_parquet()`` ...) and - for ``INSERT ... SELECT``, ``CREATE ... AS`` and
views - column level lineage with a transformation classification.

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
from sqlglot.errors import ErrorLevel, SqlglotError
from sqlglot.lineage import Node, lineage

from lineage_scanner.analysis.sql.templating import TemplateInfo, render_template
from lineage_scanner.domain.models import TransformationType
from lineage_scanner.domain.naming import normalize_table_name

logging.getLogger("sqlglot").setLevel(logging.ERROR)

DEFAULT_FALLBACK_DIALECTS: Final[tuple[str | None, ...]] = (
    None, "postgres", "snowflake", "bigquery", "tsql", "spark", "mysql", "oracle", "duckdb",
)  # fmt: skip
_PSEUDO_TABLES: Final = frozenset({"dual", "sysdummy1", "information_schema"})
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
_DATA_STATEMENTS: Final = frozenset(
    {"INSERT", "INSERT_OVERWRITE", "MERGE", "UPDATE", "DELETE", "COPY", "TRUNCATE", "SELECT_INTO"}
)
_MAX_EVIDENCE: Final = 500
_MAX_LINEAGE_DEPTH: Final = 64


@dataclass(frozen=True, slots=True)
class SqlColumnLineage:
    target_table: str
    target_column: str
    source_table: str
    source_column: str
    transformation: TransformationType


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


class SqlAnalyzer:
    """Extracts table- and column-level lineage from SQL text."""

    def __init__(
        self,
        dialect: str | None = None,
        *,
        column_lineage: bool = True,
        fallback_dialects: Sequence[str | None] = DEFAULT_FALLBACK_DIALECTS,
        max_statement_chars: int = 200_000,
    ) -> None:
        self._dialect = dialect
        self._dialects = tuple(dict.fromkeys((dialect, *fallback_dialects)))
        self._column_lineage = column_lineage
        self._max_chars = max_statement_chars

    @property
    def dialect(self) -> str | None:
        return self._dialect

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
        except (SqlglotError, ValueError):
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
            except (SqlglotError, ValueError, RecursionError):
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
            name = _table_name(table)
            if name and not (not table.db and name in cte_names) and name not in _PSEUDO_TABLES:
                sources.append(name)
        targets = [name for node in shape.target_nodes if (name := _table_name(node))]
        columns = self._column_lineage_of(shape, targets, dialect) if targets else ()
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
        )

    def _column_lineage_of(
        self, shape: _StatementShape, targets: list[str], dialect: str | None
    ) -> tuple[SqlColumnLineage, ...]:
        query = shape.query
        if not self._column_lineage or not isinstance(query, exp.Query):
            return ()
        try:
            nodes = lineage(None, query, schema={}, dialect=dialect, trim_selects=False)
        except Exception:  # noqa: BLE001 - sqlglot raises many internal error types
            return ()
        target = targets[0]
        result: list[SqlColumnLineage] = []
        for index, projection in enumerate(query.selects):
            if isinstance(projection, exp.Star):
                continue
            select_name = projection.alias_or_name or f"_col_{index}"
            node = nodes.get(select_name)
            if node is None or select_name == "*":
                continue
            target_column = shape.target_columns[index] if index < len(shape.target_columns) else select_name
            for leaf, path in _leaf_paths(node):
                if not isinstance(leaf.expression, exp.Table):
                    continue
                source_table = _table_name(leaf.expression)
                if not source_table:
                    continue
                result.append(
                    SqlColumnLineage(
                        target_table=target,
                        target_column=target_column.lower(),
                        source_table=source_table,
                        source_column=leaf.name.rsplit(".", 1)[-1].lower(),
                        transformation=_classify(path),
                    )
                )
        return tuple(dict.fromkeys(result))


@dataclass(frozen=True, slots=True)
class _StatementShape:
    """Statement-type specific view: what is written, from which query."""

    statement_type: str
    target_nodes: tuple[exp.Table, ...] = ()
    target_columns: tuple[str, ...] = ()
    query: exp.Expr | None = None
    external_sources: tuple[str, ...] = ()
    external_targets: tuple[str, ...] = ()
    self_reads: bool = False

    @classmethod
    def of(cls, node: exp.Expr) -> _StatementShape | None:
        if isinstance(node, exp.Insert):
            kind = "INSERT_OVERWRITE" if node.args.get("overwrite") else "INSERT"
            if isinstance(node.this, exp.Directory):
                return cls(kind, query=node.expression, external_targets=_literal_strings(node.this))
            table, columns = _unwrap_schema(node.this)
            return cls(kind, _maybe(table), columns, node.expression, self_reads=True)
        if isinstance(node, exp.Create):
            kind = str(node.args.get("kind") or "TABLE").upper()
            if "TABLE" not in kind and "VIEW" not in kind:
                return None
            table, columns = _unwrap_schema(node.this)
            query = node.expression if isinstance(node.expression, exp.Query) else None
            return cls(f"CREATE_{kind.replace(' ', '_')}", _maybe(table), columns, query)
        if isinstance(node, exp.Merge):
            return cls("MERGE", _maybe(_as_table(node.this)), self_reads=False)
        if isinstance(node, exp.Update):
            return cls("UPDATE", _maybe(_as_table(node.this)))
        if isinstance(node, exp.Delete):
            return cls("DELETE", _maybe(_as_table(node.this)))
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
                return cls("SELECT_INTO", _maybe(_as_table(into.this)), query=None)
            return cls("SELECT")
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


def _table_name(table: exp.Table) -> str | None:
    if not isinstance(table.this, exp.Identifier):
        return None
    parts = []
    for part in table.parts:
        if not isinstance(part, exp.Identifier):
            return None
        parts.append(f'"{part.name}"' if part.args.get("quoted") else part.name)
    name = normalize_table_name(".".join(parts))
    return name or None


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


def _leaf_paths(root: Node) -> Iterator[tuple[Node, tuple[Node, ...]]]:
    stack: list[tuple[Node, tuple[Node, ...]]] = [(root, (root,))]
    while stack:
        current, path = stack.pop()
        if not current.downstream:
            yield current, path
        elif len(path) < _MAX_LINEAGE_DEPTH:
            stack.extend((child, (*path, child)) for child in current.downstream)


def _classify(path: tuple[Node, ...]) -> TransformationType:
    result = TransformationType.IDENTITY
    for node in path[:-1]:
        expression = node.expression
        inner = expression.this if isinstance(expression, exp.Alias) else expression
        if isinstance(inner, exp.Column | exp.Table | exp.Subquery | exp.Query):
            continue
        if isinstance(inner, exp.Expr) and inner.find(exp.AggFunc) is not None:
            return TransformationType.AGGREGATION
        result = TransformationType.TRANSFORMATION
    return result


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
        if name and name not in ctes and name not in _KEYWORDS and name not in _PSEUDO_TABLES:
            names.append(name)
    return list(dict.fromkeys(names))


def _naive_split(sql: str) -> list[tuple[str, int]]:
    chunks: list[tuple[str, int]] = []
    line = 1
    for chunk in sql.split(";"):
        leading = len(chunk) - len(chunk.lstrip())
        chunks.append((chunk.strip(), line + chunk[:leading].count("\n")))
        line += chunk.count("\n")
    return chunks
