"""Extractor registry and the composition root that wires shared services."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from importlib.metadata import entry_points
from pathlib import Path

from lineage_scanner.analysis.code.analyzer import CodeAnalysisOptions, CodeAnalyzer
from lineage_scanner.analysis.code.literals import LiteralClassifier
from lineage_scanner.analysis.code.modules import ModuleResolver
from lineage_scanner.analysis.code.rules import (
    AssignmentRule,
    CallRule,
    RuleEngine,
    builtin_assignment_rules,
    builtin_rules,
    load_plugin_rules,
    load_rule_file,
    without_disabled,
)
from lineage_scanner.analysis.sql.analyzer import SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import SchemaLookup
from lineage_scanner.analysis.sql.mapper import SqlLineageMapper
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.extractors.api_specs import ApiSpecExtractor
from lineage_scanner.extractors.base import ExtractionContext, Extractor
from lineage_scanner.extractors.code import CodeExtractor
from lineage_scanner.extractors.config_files import ConfigFileExtractor
from lineage_scanner.extractors.notebook import NotebookExtractor
from lineage_scanner.extractors.shell import ShellExtractor
from lineage_scanner.extractors.sql_file import SqlFileExtractor
from lineage_scanner.extractors.terraform import TerraformExtractor

PLUGIN_GROUP = "lineage_scanner.extractors"
ExtractorFactory = Callable[[ExtractionContext], Extractor]
BUILTIN_EXTRACTORS: tuple[ExtractorFactory, ...] = (
    ApiSpecExtractor,
    NotebookExtractor,
    SqlFileExtractor,
    ShellExtractor,
    TerraformExtractor,
    CodeExtractor,
    ConfigFileExtractor,
)
_log = logging.getLogger(__name__)


class ExtractorRegistry:
    """Chain of responsibility: the highest-priority supporting extractor wins."""

    def __init__(self, extractors: Iterable[Extractor]) -> None:
        self._extractors = sorted(extractors, key=lambda e: -e.priority)

    @property
    def extractors(self) -> tuple[Extractor, ...]:
        return tuple(self._extractors)

    def select(self, file: SourceFile, head: str) -> Extractor | None:
        return next((e for e in self._extractors if e.supports(file, head)), None)

    @classmethod
    def create(
        cls,
        config: ScanConfig,
        project: str,
        catalog: SchemaLookup | None = None,
        modules: ModuleResolver | None = None,
    ) -> ExtractorRegistry:
        context = build_context(config, project, catalog, modules)
        factories: list[ExtractorFactory] = list(BUILTIN_EXTRACTORS)
        if config.load_plugins:
            factories.extend(_plugin_factories())
        return cls(factory(context) for factory in factories)


def build_context(
    config: ScanConfig,
    project: str,
    catalog: SchemaLookup | None = None,
    modules: ModuleResolver | None = None,
) -> ExtractionContext:
    """Composition root: instantiate and wire every shared service once.

    ``catalog`` (known table schemas) and ``modules`` (Python modules of the project) are facts collected
    before extraction; without them every file is analysed in isolation.
    """
    resolver = DatasetResolver(sql_namespace=config.sql_namespace)
    call_rules, assignment_rules = collect_rules(config)
    engine = RuleEngine(call_rules, assignment_rules)
    analyzer = SqlAnalyzer(config.sql_dialect, column_lineage=config.column_lineage, catalog=catalog)
    sql = SqlLineageMapper(analyzer, resolver)
    classifier = LiteralClassifier(resolver)
    code = CodeAnalyzer(
        engine,
        sql,
        resolver,
        classifier,
        options=CodeAnalysisOptions(include_dynamic=config.include_dynamic, include_literals=config.include_literals),
        modules=modules if config.cross_module else None,
    )
    return ExtractionContext(config, project, resolver, sql, engine, classifier, code)


def collect_rules(config: ScanConfig) -> tuple[list[CallRule], list[AssignmentRule]]:
    call_rules: list[CallRule] = list(builtin_rules())
    assignment_rules: list[AssignmentRule] = list(builtin_assignment_rules())
    for path in config.rule_files:
        extra_calls, extra_assignments = load_rule_file(Path(path))
        call_rules.extend(extra_calls)
        assignment_rules.extend(extra_assignments)
    if config.load_plugins:
        plugin_calls, plugin_assignments = load_plugin_rules()
        call_rules.extend(plugin_calls)
        assignment_rules.extend(plugin_assignments)
    return (
        without_disabled(call_rules, config.disabled_rules),
        without_disabled(assignment_rules, config.disabled_rules),
    )


def _plugin_factories() -> list[ExtractorFactory]:
    factories: list[ExtractorFactory] = []
    for entry in entry_points(group=PLUGIN_GROUP):
        try:
            factories.append(entry.load())
        except Exception:  # noqa: BLE001 - a broken plugin must not break scanning
            _log.warning("Failed to load extractor plugin %s", entry.name, exc_info=True)
    return factories
