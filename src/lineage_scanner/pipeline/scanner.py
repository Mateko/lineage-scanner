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

from lineage_scanner.analysis.code.application import ApplicationIndex
from lineage_scanner.analysis.code.dagster_io import DagsterIndex
from lineage_scanner.analysis.code.declarations import shared_parses
from lineage_scanner.analysis.code.exchange import with_exchanged_columns
from lineage_scanner.analysis.code.linking import LINKED_PATH, CrossModuleLinker
from lineage_scanner.analysis.code.modules import ModuleIndex
from lineage_scanner.analysis.iac.terraform import FileReader, TerraformIndex, is_terraform_file
from lineage_scanner.analysis.sql.catalog import SchemaCatalog
from lineage_scanner.cache import CacheStats, Recorder, ScanCache, Trace, traced
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import DiscoveryOptions, FileDiscovery, SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.graph import LineageGraph, LineageGraphBuilder
from lineage_scanner.domain.models import Diagnostic, ExtractionResult, Severity, SourceLocation
from lineage_scanner.extractors.registry import ExtractorRegistry, build_context
from lineage_scanner.facts import RepositoryFacts
from lineage_scanner.schemas.collector import SchemaCollection, SchemaCollector
from lineage_scanner.schemas.openlineage import located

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
    cache: CacheStats | None = None
    """Reuse statistics of an incremental scan (``cache`` enabled)."""


class Scanner:
    """Facade over discovery -> extraction -> graph building."""

    def __init__(self, config: ScanConfig | None = None) -> None:
        self._config = config or ScanConfig()

    @property
    def config(self) -> ScanConfig:
        return self._config

    def discover(self, root: Path, ignore: Path | None = None) -> list[SourceFile]:
        """Files to scan; ``ignore`` (the cache database) is skipped when it lies inside ``root``."""
        options = DiscoveryOptions(
            include=self._config.include,
            exclude=(*self._config.exclude, *_own_files(root, ignore)),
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
        cache = ScanCache.open(self._config, root, project) if self._config.cache else None
        files = self.discover(root, ignore=cache.path if cache else None)
        if cache is not None:
            cache.index(files)
        terraform = self.index_terraform(root, files)
        with shared_parses():  # the models the schemas are read from are those of the application
            schemas = self.collect_schemas(files, cache)
            dagster = self.index_dagster(root, files, cache)
            application = self.index_application(files, cache)
        facts = RepositoryFacts(
            schemas.catalog, self.index_modules(files), terraform, FileReader(str(root)), dagster, application
        )
        results = self._results(files, project, facts, cache, progress)
        linked = self.link(results, project, schemas.catalog)
        builder = LineageGraphBuilder(infer_cooccurrence=self._config.infer_cooccurrence)
        graph = builder.add_all(results).add_derived(linked).add_diagnostics(schemas.diagnostics).build()
        graph = located(graph, self._config.schema_files, self._config.sql_namespace)
        if self._config.min_confidence > 0:
            graph = graph.filtered(self._config.min_confidence)
        graph = graph.with_schemas(schemas.catalog.dataset_schemas(graph.datasets.values()))
        graph = with_exchanged_columns(graph, application.routes)
        if cache is not None:
            cache.save(files)
        return ScanResult(
            root=root,
            config=self._config,
            graph=graph,
            results=tuple(results),
            duration_seconds=time.perf_counter() - started,
            files=tuple(files),
            catalog=schemas.catalog,
            linked=linked,
            cache=cache.stats if cache is not None else None,
        )

    def collect_schemas(self, files: list[SourceFile], cache: ScanCache | None = None) -> SchemaCollection:
        """Table schemas known before extraction (explicit schema files + repository, see ``infer_schemas``)."""
        if not self._config.column_lineage:
            return SchemaCollection(SchemaCatalog())
        collector = SchemaCollector.create(self._config.sql_dialect, load_plugins=self._config.load_plugins)
        scanned = files if self._config.infer_schemas else []
        if cache is None:
            return collector.collect(scanned, self._config.schema_files)
        key = cache.schema_key(*collector.inputs(scanned), self._config.schema_files)
        collection = cache.schemas(key)
        if collection is None:
            collection = collector.collect(scanned, self._config.schema_files)
            cache.remember_schemas(key, collection)
        return collection

    @staticmethod
    def index_terraform(root: Path, files: list[SourceFile]) -> TerraformIndex | None:
        """Evaluated symbols of the Terraform modules (directories of ``.tf`` files) of the repository."""
        sources = [(f.relative_path, f.read_text()) for f in files if is_terraform_file(f.relative_path)]
        return TerraformIndex.build(root, sources) if sources else None

    @staticmethod
    def index_dagster(root: Path, files: list[SourceFile], cache: ScanCache | None = None) -> DagsterIndex:
        """Where the IO managers of the repository's Dagster code locations store each asset."""
        python = [f for f in files if f.language is Language.PYTHON]
        key = cache.modules_key(python) if cache is not None else ""
        index = cache.dagster(key) if cache is not None else None
        if index is None:
            sources = [(f.relative_path, text) for f in python if "dagster" in (text := f.read_text())]
            index = DagsterIndex.build(sources, (f.relative_path for f in python), FileReader(str(root)).read)
            if cache is not None:
                cache.remember_dagster(key, index)
        return index

    @staticmethod
    def index_application(files: list[SourceFile], cache: ScanCache | None = None) -> ApplicationIndex:
        """The ORM models and API routes the repository's Python, JavaScript and TypeScript modules declare."""
        python = [f for f in files if f.language is Language.PYTHON]
        scripts = [f for f in files if f.language in (Language.JAVASCRIPT, Language.TYPESCRIPT)]
        paths = [f.relative_path for f in python]
        key = cache.modules_key([*python, *scripts]) if cache is not None else ""
        index = cache.application(key, paths) if cache is not None else None
        if index is None:
            index = ApplicationIndex.build(
                ((f.relative_path, f.read_text()) for f in python),
                paths,
                {f.relative_path: f.read_text() for f in scripts},
            )
            if cache is not None:
                cache.remember_application(key, index)
        return index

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
        context = build_context(self._config, project, RepositoryFacts(catalog=catalog))
        return CrossModuleLinker.create(context.resolver, context.sql).link(linkages)

    def _results(
        self,
        files: list[SourceFile],
        project: str,
        facts: RepositoryFacts,
        cache: ScanCache | None,
        progress: ProgressCallback | None,
    ) -> list[ExtractionResult]:
        """Per-file results in discovery order: reused from the cache or extracted (in parallel)."""
        reused, pending = cache.partition(files, facts) if cache is not None else ({}, files)
        if progress:
            for file in files:
                if file.relative_path in reused:
                    progress(file)
        extracted: dict[str, ExtractionResult] = {}
        for file, result, trace in self._extract_all(pending, project, facts, cache is not None, progress):
            extracted[file.relative_path] = result
            if cache is not None:
                cache.remember(file, result, trace)
        return [reused.get(f.relative_path) or extracted[f.relative_path] for f in files]

    def _extract_all(
        self,
        files: list[SourceFile],
        project: str,
        facts: RepositoryFacts,
        record: bool,
        progress: ProgressCallback | None,
    ) -> Iterator[tuple[SourceFile, ExtractionResult, Trace]]:
        workers = self._config.workers or os.cpu_count() or 1
        if workers <= 1 or len(files) < _PARALLEL_THRESHOLD:
            unit = ExtractionUnit.create(self._config, project, facts, record=record)
            for file in files:
                yield (file, *unit.extract(file))
                if progress:
                    progress(file)
            return
        initargs = (self._config, project, facts, record)
        with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker, initargs=initargs) as pool:
            chunk = max(1, min(32, len(files) // (workers * 4) or 1))
            for file, (result, trace) in zip(files, pool.map(_worker_extract, files, chunksize=chunk), strict=True):
                yield file, result, trace
                if progress:
                    progress(file)


@dataclass(frozen=True, slots=True)
class ExtractionUnit:
    """The extractors of one process; with a recorder, the repository facts each file consults are traced."""

    registry: ExtractorRegistry
    recorder: Recorder | None = None

    @classmethod
    def create(
        cls, config: ScanConfig, project: str, facts: RepositoryFacts, *, record: bool = False
    ) -> ExtractionUnit:
        if not record:
            return cls(ExtractorRegistry.create(config, project, facts))
        recorder = Recorder()
        return cls(ExtractorRegistry.create(config, project, traced(facts, recorder)), recorder)

    def extract(self, file: SourceFile) -> tuple[ExtractionResult, Trace]:
        if self.recorder is None:
            return extract_file(self.registry, file), ()
        self.recorder.take()
        result = extract_file(self.registry, file)
        return result, self.recorder.take()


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


_WORKER: ExtractionUnit | None = None


def _init_worker(config: ScanConfig, project: str, facts: RepositoryFacts, record: bool) -> None:
    global _WORKER  # noqa: PLW0603 - per-process unit initialised once by the pool
    _WORKER = ExtractionUnit.create(config, project, facts, record=record)


def _worker_extract(file: SourceFile) -> tuple[ExtractionResult, Trace]:
    if _WORKER is None:  # pragma: no cover - initializer always runs first
        raise RuntimeError("worker not initialised")
    return _WORKER.extract(file)


def scan(path: str | os.PathLike[str], config: ScanConfig | None = None, **overrides: object) -> ScanResult:
    """Convenience API: ``scan("repo", sql_dialect="snowflake")``."""
    root = Path(path)
    effective = config or ScanConfig.load(root, overrides=dict(overrides))
    return Scanner(effective).scan(root)


def _own_files(root: Path, ignore: Path | None) -> tuple[str, ...]:
    """gitignore-style patterns for the cache database (and its journal) when it lives inside ``root``."""
    if ignore is None:
        return ()
    try:
        relative = ignore.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return ()
    return (f"/{relative}", f"/{relative}-journal", f"/{relative}-wal", f"/{relative}-shm")
