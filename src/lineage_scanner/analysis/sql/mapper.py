"""Translate :class:`SqlAnalysis` results into domain accesses and flows."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Final

from lineage_scanner.analysis.sql.analyzer import SqlAnalysis, SqlAnalyzer, SqlStatementLineage
from lineage_scanner.domain.cloud import name_parts
from lineage_scanner.domain.models import (
    COLUMNS_ATTRIBUTE,
    CONDITION_ATTRIBUTE,
    Access,
    AccessMode,
    ColumnMapping,
    Confidence,
    Dataset,
    DatasetKind,
    Diagnostic,
    Flow,
    Job,
    Severity,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.domain.redaction import evidence

_CONDITIONAL: Final = frozenset({"UPDATE", "DELETE", "MERGE"})
"""Statements whose condition reads the rows of their target they write."""
_PLAIN_IDENTIFIER: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_BACKTICK_DIALECTS: Final = frozenset({"bigquery", "databricks", "spark", "spark2", "hive", "mysql"})
_SYSTEM_DIALECTS: Final = {
    "bigquery": "bigquery", "snowflake": "snowflake", "redshift": "redshift", "databricks": "databricks",
    "glue": "athena", "athena": "athena", "trino": "trino", "clickhouse": "clickhouse", "teradata": "teradata",
}  # fmt: skip


def quote_name(name: str, dialect: str | None = None) -> str:
    """A dotted relation name as SQL of ``dialect``: parts that are not plain identifiers are quoted."""
    quote = "`" if dialect in _BACKTICK_DIALECTS else '"'
    return ".".join(
        part if _PLAIN_IDENTIFIER.fullmatch(part) else f"{quote}{part.replace(quote, '')}{quote}"
        for part in name_parts(name)
    )


def _dialect(context: SqlContext) -> str | None:
    """The context's dialect, else the one of the engine its tables live in."""
    return context.dialect or (_SYSTEM_DIALECTS.get(context.system) if context.system else None)


@dataclass(slots=True)
class SqlFindings:
    accesses: list[Access] = field(default_factory=list)
    flows: list[Flow] = field(default_factory=list)
    diagnostics: list[Diagnostic] = field(default_factory=list)

    def extend(self, other: SqlFindings) -> None:
        self.accesses.extend(other.accesses)
        self.flows.extend(other.flows)
        self.diagnostics.extend(other.diagnostics)


@dataclass(frozen=True, slots=True)
class SqlContext:
    """Where a piece of SQL was found."""

    job: Job
    path: str
    line: int = 1
    detector: str = "sql"
    confidence: float = Confidence.HIGH
    system: str | None = None
    attributes: Mapping[str, str] = field(default_factory=dict)
    relative_lines: bool = True
    dialect: str | None = None
    """The engine's dialect when known (tried before the configured one and the fallbacks)."""


class SqlLineageMapper:
    """Shared by every extractor that meets SQL (files, code, notebooks, shell, configs)."""

    def __init__(self, analyzer: SqlAnalyzer, resolver: DatasetResolver) -> None:
        self._analyzer = analyzer
        self._resolver = resolver
        self._dialects: dict[str, SqlAnalyzer] = {}

    @property
    def analyzer(self) -> SqlAnalyzer:
        return self._analyzer

    def map_sql(self, sql: str, context: SqlContext) -> SqlFindings:
        return self.map_analysis(self._for(_dialect(context)).analyze(sql), context)

    def map_derived(self, name: str, query: str, context: SqlContext) -> SqlFindings:
        """``query`` defines (or fills) the relation ``name``: a view, a scheduled query's destination.

        A plain query is mapped as ``CREATE VIEW <name> AS <query>`` - table and column lineage into ``name``;
        anything else (a script, DML) is mapped as written. The prefix shares the query's first line, so
        statement lines still map onto the file.
        """
        analyzer = self._for(_dialect(context))
        body = query.strip().rstrip(";").rstrip()
        leading = query[: len(query) - len(query.lstrip())].count("\n")
        context = replace(context, line=context.line + leading) if context.relative_lines and leading else context
        if body and analyzer.is_query_only(body):
            return self.map_analysis(analyzer.analyze(f"CREATE VIEW {quote_name(name, _dialect(context))} AS {body}"),
                                     context)  # fmt: skip
        return self.map_analysis(analyzer.analyze(query), context)

    def _for(self, dialect: str | None) -> SqlAnalyzer:
        if dialect is None:
            return self._analyzer
        if dialect not in self._dialects:
            self._dialects[dialect] = self._analyzer.preferring(dialect)
        return self._dialects[dialect]

    def map_analysis(self, analysis: SqlAnalysis, context: SqlContext) -> SqlFindings:
        findings = SqlFindings()
        for statement in analysis.statements:
            findings.extend(self._map_statement(statement, context))
        for error in analysis.errors:
            findings.diagnostics.append(
                Diagnostic(SourceLocation(context.path, context.line), error, Severity.INFO, "sql")
            )
        return findings

    def _map_statement(self, statement: SqlStatementLineage, context: SqlContext) -> SqlFindings:
        findings = SqlFindings()
        line = context.line + statement.line - 1 if context.relative_lines else context.line
        location = SourceLocation(context.path, line)
        confidence = context.confidence if statement.parsed else min(context.confidence, Confidence.MEDIUM)
        snippet = evidence(statement.text)
        read = self._read_columns(statement, context.system)

        def access(
            dataset: Dataset, mode: AccessMode, columns: tuple[str, ...] = (), condition: tuple[str, ...] = ()
        ) -> Access:
            attributes = {**context.attributes, "statement": statement.statement_type}
            if columns:
                attributes[COLUMNS_ATTRIBUTE] = ",".join(columns)
            if condition:
                attributes[CONDITION_ATTRIBUTE] = ",".join(condition)
            return Access(
                dataset=dataset,
                mode=mode,
                job=context.job,
                location=location,
                detector=context.detector,
                confidence=confidence,
                evidence=snippet,
                attributes=freeze_attributes(attributes),
            )

        sources = self._tables(statement.sources, context.system)
        sources += self._locations(statement.external_sources)
        targets = self._tables(statement.targets, context.system)
        targets += self._locations(statement.external_targets)
        target_mode = AccessMode.WRITE if statement.writes_data else AccessMode.REFERENCE
        findings.accesses.extend(access(d, AccessMode.READ, read.get(d.id, ())) for d in sources)
        conditional = statement.statement_type in _CONDITIONAL
        for target in targets:
            primary = target == targets[0]
            condition = read.get(target.id, ()) if primary and conditional and target not in sources else ()
            written = statement.written_columns if primary else ()
            findings.accesses.append(access(target, target_mode, written, condition))
        if target_mode is AccessMode.WRITE:
            columns = self._columns_by_source(statement, context.system)
            for target in targets:
                for source in sources:
                    findings.flows.append(
                        Flow(
                            source=source,
                            target=target,
                            job=context.job,
                            location=location,
                            detector=context.detector,
                            confidence=confidence,
                            columns=columns.get(source.id, ()) if target == targets[0] else (),
                        )
                    )
        return findings

    def _tables(self, names: tuple[str, ...], system: str | None) -> list[Dataset]:
        datasets = (self._resolver.table(name, system) for name in names)
        return list(dict.fromkeys(d for d in datasets if d is not None))

    def _locations(self, locations: tuple[str, ...]) -> list[Dataset]:
        datasets: list[Dataset] = []
        for location in locations:
            if location.startswith("@"):
                datasets.append(Dataset("stage", location.lstrip("@"), DatasetKind.OBJECT_STORE))
                continue
            dataset = self._resolver.resolve(location, DatasetKind.FILE)
            if dataset is not None:
                datasets.append(dataset)
        return list(dict.fromkeys(datasets))

    def _read_columns(self, statement: SqlStatementLineage, system: str | None) -> dict[str, tuple[str, ...]]:
        """The columns the statement reads, by dataset."""
        found: dict[str, list[str]] = {}
        for table, column in statement.read_columns:
            dataset = self._resolver.table(table, system)
            if dataset is not None:
                found.setdefault(dataset.id, []).append(column)
        return {key: tuple(dict.fromkeys(columns)) for key, columns in found.items()}

    def _columns_by_source(
        self, statement: SqlStatementLineage, system: str | None
    ) -> dict[str, tuple[ColumnMapping, ...]]:
        grouped: dict[str, list[ColumnMapping]] = {}
        for column in statement.columns:
            dataset = self._resolver.table(column.source_table, system)
            if dataset is None:
                continue
            grouped.setdefault(dataset.id, []).append(
                ColumnMapping(column.target_column, column.source_column, column.transformation)
            )
        return {key: tuple(dict.fromkeys(value)) for key, value in grouped.items()}
