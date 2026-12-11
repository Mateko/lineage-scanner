"""Application service: discover files, extract in parallel, build the graph."""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

from lineage_scanner.analysis.code.linking import LINKED_PATH, CrossModuleLinker
from lineage_scanner.analysis.code.modules import ModuleIndex
from lineage_scanner.analysis.sql.catalog import SchemaCatalog
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import DiscoveryOptions, FileDiscovery, SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.graph import LineageGraph, LineageGraphBuilder
from lineage_scanner.domain.models import Diagnostic, ExtractionResult, Severity, SourceLocation
from lineage_scanner.extractors.registry import ExtractorRegistry, build_context
from lineage_scanner.schemas.collector import SchemaCollection, SchemaCollector

_HEAD_BYTES: Final = 4096
_PARALLEL_THRESHOLD: Final = 24
_log = logging.getLogger(__name__)

ProgressCallback = Callable[[SourceFile], None]


@dataclass(frozen=True, slots=True)
class ScanResult:
    root: Path
    config: ScanConfig
    graph: LineageGraph
    results: tuple[ExtractionResult, ...]
    duration_seconds: float
    files: tuple[SourceFile, ...] = field(default=())
    catalog: SchemaCatalog = field(default_factory=SchemaCatalog)
    linked: ExtractionResult = field(default_factory=lambda: ExtractionResult(path=LINKED_PATH, language="python"))
    """Accesses and flows found by following data-flow across Python modules."""


class Scanner:
    """Facade over discovery -> extraction -> graph building."""

    def __init__(self, config: ScanConfig | None = None) -> None:
        self._config = config or ScanConfig()

    @property
    def config(self) -> ScanConfig:
        return self._config

    def discover(self, root: Path) -> list[SourceFile]:
        options = DiscoveryOptions(
            include=self._config.include,
            exclude=self._config.exclude,
            respect_gitignore=self._config.respect_gitignore,
            max_file_size=self._config.max_file_size_kb * 1024,
            follow_symlinks=self._config.follow_symlinks,
        )
        return list(FileDiscovery(options).discover(root))

    def scan(self, root: Path, progress: ProgressCallback | None = None) -> ScanResult:
        started = time.perf_counter()
        root = root.resolve()
        if not root.exists():
            raise FileNotFoundError(root)
        project = self._config.project_name(root)
        files = self.discover(root)
        schemas = self.collect_schemas(files)
        modules = self.index_modules(files)
        results = list(self._extract_all(files, project, schemas.catalog, modules, progress))
        linked = self.link(results, project, schemas.catalog)
        builder = LineageGraphBuilder(infer_cooccurrence=self._config.infer_cooccurrence)
        graph = builder.add_all(results).add_derived(linked).add_diagnostics(schemas.diagnostics).build()
        if self._config.min_confidence > 0:
            graph = graph.filtered(self._config.min_confidence)
        return ScanResult(
            root=root,
            config=self._config,
            graph=graph,
            results=tuple(results),
            duration_seconds=time.perf_counter() - started,
            files=tuple(files),
            catalog=schemas.catalog,
            linked=linked,
        )

    def collect_schemas(self, files: list[SourceFile]) -> SchemaCollection:
        """Table schemas known before extraction (explicit schema files + repository, see ``infer_schemas``)."""
        if not self._config.column_lineage:
            return SchemaCollection(SchemaCatalog())
        collector = SchemaCollector.create(self._config.sql_dialect, load_plugins=self._config.load_plugins)
        return collector.collect(files if self._config.infer_schemas else (), self._config.schema_files)

    def index_modules(self, files: list[SourceFile]) -> ModuleIndex | None:
        """Python modules of the project, so imports of project code can be followed (``cross_module``)."""
        if not self._config.cross_module:
            return None
        return ModuleIndex.from_paths(f.relative_path for f in files if f.language is Language.PYTHON)

    def link(self, results: list[ExtractionResult], project: str, catalog: SchemaCatalog) -> ExtractionResult:
        """Resolve the per-module data-flow summaries against each other."""
        linkages = [r.linkage for r in results if r.linkage is not None]
        if not linkages:
            return ExtractionResult(path=LINKED_PATH, language="python")
        context = build_context(self._config, project, catalog)
        return CrossModuleLinker.create(context.resolver, context.sql).link(linkages)

    def _extract_all(
        self,
        files: list[SourceFile],
        project: str,
        catalog: SchemaCatalog,
        modules: ModuleIndex | None,
        progress: ProgressCallback | None,
    ) -> Iterator[ExtractionResult]:
        workers = self._config.workers or os.cpu_count() or 1
        if workers <= 1 or len(files) < _PARALLEL_THRESHOLD:
            registry = ExtractorRegistry.create(self._config, project, catalog, modules)
            for file in files:
                yield extract_file(registry, file)
                if progress:
                    progress(file)
            return
        with ProcessPoolExecutor(
            max_workers=workers, initializer=_init_worker, initargs=(self._config, project, catalog, modules)
        ) as pool:
            chunk = max(1, min(32, len(files) // (workers * 4) or 1))
            for file, result in zip(files, pool.map(_worker_extract, files, chunksize=chunk), strict=True):
                yield result
                if progress:
                    progress(file)


def extract_file(registry: ExtractorRegistry, file: SourceFile) -> ExtractionResult:
    """Run the matching extractor; never raises (errors become diagnostics)."""
    try:
        content = file.read_text()
        extractor = registry.select(file, content[:_HEAD_BYTES])
        if extractor is None:
            return ExtractionResult(path=file.relative_path, language=file.language.value)
        return extractor.extract(file, content)
    except Exception as error:  # noqa: BLE001 - one bad file must not abort a repository scan
        _log.debug("extraction failed for %s", file.relative_path, exc_info=True)
        return ExtractionResult(
            path=file.relative_path,
            language=file.language.value,
            diagnostics=[
                Diagnostic(SourceLocation(file.relative_path), f"extraction failed: {error!r}", Severity.ERROR)
            ],
        )


_WORKER_REGISTRY: ExtractorRegistry | None = None


def _init_worker(config: ScanConfig, project: str, catalog: SchemaCatalog, modules: ModuleIndex | None) -> None:
    global _WORKER_REGISTRY  # noqa: PLW0603 - per-process cache initialised once by the pool
    _WORKER_REGISTRY = ExtractorRegistry.create(config, project, catalog, modules)


def _worker_extract(file: SourceFile) -> ExtractionResult:
    if _WORKER_REGISTRY is None:  # pragma: no cover - initializer always runs first
        raise RuntimeError("worker not initialised")
    return extract_file(_WORKER_REGISTRY, file)


def scan(path: str | os.PathLike[str], config: ScanConfig | None = None, **overrides: object) -> ScanResult:
    """Convenience API: ``scan("repo", sql_dialect="snowflake")``."""
    root = Path(path)
    effective = config or ScanConfig.load(root, overrides=dict(overrides))
    return Scanner(effective).scan(root)
