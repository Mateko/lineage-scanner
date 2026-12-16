"""Builds the :class:`SchemaCatalog` of a repository before extraction starts."""

from __future__ import annotations

import graphlib
import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from importlib.metadata import entry_points
from pathlib import Path
from typing import Final

import yaml

from lineage_scanner.analysis.sql.analyzer import RelationDefinition, SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaCatalog, SchemaCatalogBuilder, SchemaOrigin
from lineage_scanner.analysis.sql.columns import ColumnLineageResolver
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import Diagnostic, Severity, SourceLocation
from lineage_scanner.schemas.formats import SchemaFormatError
from lineage_scanner.schemas.providers import (
    BUILTIN_SCHEMA_PROVIDERS,
    SchemaProvider,
    SchemaProviderFactory,
    read_schema_file,
)

PLUGIN_GROUP: Final = "lineage_scanner.schema_providers"
_MAX_PASSES: Final = 3
_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SchemaCollection:
    catalog: SchemaCatalog
    diagnostics: tuple[Diagnostic, ...] = ()


@dataclass(frozen=True, slots=True)
class _Pending:
    path: str
    definition: RelationDefinition


class SchemaCollector:
    """Explicit schema files + repository providers -> resolved catalog.

    Every provider that supports a file reads it (a YAML file may hold dbt properties or a CloudFormation table);
    each provider is first prepared with all the files it supports.

    Derived relations (``CREATE VIEW v AS SELECT * FROM t``, dbt models) are resolved in dependency order so
    stars expand through whole chains of views/models; names that only match after qualification get a few
    extra passes.
    """

    def __init__(self, analyzer: SqlAnalyzer, providers: Sequence[SchemaProvider] | None = None) -> None:
        self._providers = list(providers) if providers is not None else [f(analyzer) for f in BUILTIN_SCHEMA_PROVIDERS]

    @classmethod
    def create(cls, dialect: str | None = None, *, load_plugins: bool = True) -> SchemaCollector:
        analyzer = SqlAnalyzer(dialect)
        factories: list[SchemaProviderFactory] = list(BUILTIN_SCHEMA_PROVIDERS)
        if load_plugins:
            factories.extend(_plugin_factories())
        return cls(analyzer, [factory(analyzer) for factory in factories])

    def inputs(self, files: Iterable[SourceFile]) -> tuple[list[SourceFile], list[Path]]:
        """What :meth:`collect` reads: the scanned files some provider wants, and files outside the scan."""
        relevant: list[SourceFile] = []
        external: list[Path] = []
        for file, providers in self._assign(files):
            relevant.append(file)
            for provider in providers:
                external.extend(provider.inputs(file))
        return relevant, external

    def collect(self, files: Iterable[SourceFile] = (), schema_files: Iterable[Path] = ()) -> SchemaCollection:
        builder = SchemaCatalog.builder()
        diagnostics: list[Diagnostic] = []
        for path in schema_files:
            try:
                builder.add_all(read_schema_file(path))
            except (OSError, SchemaFormatError, yaml.YAMLError, UnicodeError) as error:
                diagnostics.append(_diagnostic(str(path), f"cannot read schema file: {error}", Severity.ERROR))
        pending: list[_Pending] = []
        for file, providers in self._assign(files):
            try:
                content = file.read_text()
            except OSError as error:
                diagnostics.append(_diagnostic(file.relative_path, f"schema collection failed: {error!r}"))
                continue
            for provider in providers:
                try:
                    facts = provider.collect(file, content)
                except Exception as error:  # noqa: BLE001 - one bad file must not stop schema collection
                    _log.debug("schema collection failed for %s", file.relative_path, exc_info=True)
                    diagnostics.append(_diagnostic(file.relative_path, f"schema collection failed: {error!r}"))
                    continue
                builder.add_all(facts.relations)
                pending.extend(_Pending(file.relative_path, d) for d in facts.definitions)
        _resolve(builder, pending)
        return SchemaCollection(builder.build(), tuple(diagnostics))

    def _assign(self, files: Iterable[SourceFile]) -> list[tuple[SourceFile, list[SchemaProvider]]]:
        """The files some provider supports, with those providers - each prepared with all of its files."""
        assigned = [(file, _hinted(file, [p for p in self._providers if p.supports(file)])) for file in files]
        assigned = [(file, providers) for file, providers in assigned if providers]
        for provider in self._providers:
            try:
                provider.prepare([file for file, providers in assigned if provider in providers])
            except Exception:  # noqa: BLE001 - a broken plugin must not stop schema collection
                _log.warning("schema provider %s failed to prepare", provider.name, exc_info=True)
        return assigned


def _hinted(file: SourceFile, providers: list[SchemaProvider]) -> list[SchemaProvider]:
    """The providers that read ``file``: those without a hint, and those whose hint its content matches."""
    if all(provider.hint is None for provider in providers):
        return providers
    try:
        content = file.read_text()
    except OSError:
        return [provider for provider in providers if provider.hint is None]
    return [p for p in providers if p.hint is None or p.hint.search(content)]


def _resolve(builder: SchemaCatalogBuilder, pending: list[_Pending]) -> None:
    """Infer output columns of derived relations, upstream first."""
    resolver = ColumnLineageResolver(builder)  # sees relations as soon as they are added
    remaining = list(_topological(pending))
    for _ in range(_MAX_PASSES):
        unresolved: list[_Pending] = []
        for item in remaining:
            definition = item.definition
            known = builder.lookup(definition.name)
            if known is not None and known.origin >= SchemaOrigin.INFERRED:
                continue
            assert definition.query is not None
            columns = resolver.output_columns(definition.query, definition.dialect)
            if columns:
                builder.add(RelationSchema(definition.name, columns, SchemaOrigin.INFERRED, item.path))
            else:
                unresolved.append(item)
        if len(unresolved) == len(remaining):
            return
        remaining = unresolved


def _topological(pending: list[_Pending]) -> list[_Pending]:
    by_name: dict[str, list[_Pending]] = {}
    for item in pending:
        by_name.setdefault(item.definition.name, []).append(item)
    graph = {
        name: {dep for item in items for dep in item.definition.dependencies if dep in by_name and dep != name}
        for name, items in by_name.items()
    }
    try:
        order = list(graphlib.TopologicalSorter(graph).static_order())
    except graphlib.CycleError:
        order = list(by_name)
    return [item for name in order for item in by_name.get(name, ())]


def _diagnostic(path: str, message: str, severity: Severity = Severity.WARNING) -> Diagnostic:
    return Diagnostic(SourceLocation(path), message, severity, "schema")


def _plugin_factories() -> list[SchemaProviderFactory]:
    factories: list[SchemaProviderFactory] = []
    for entry in entry_points(group=PLUGIN_GROUP):
        try:
            factories.append(entry.load())
        except Exception:  # noqa: BLE001 - a broken plugin must not break scanning
            _log.warning("Failed to load schema provider plugin %s", entry.name, exc_info=True)
    return factories
