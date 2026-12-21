"""Incremental scanning: reuse what unchanged files yielded last time.

* Per file: the result is keyed by content, path, language and the scan context (scanner code, libraries,
  configuration, rules, plugins) and carries the :mod:`~lineage_scanner.cache.trace` of the repository facts
  it consulted; it is reused when the key matches and the trace still verifies.
* Per repository: the schema catalog changes rarely ("durable" input, as Salsa calls it) - it is reused as a
  whole while the files the schema providers read are unchanged; so are the Dagster index and the models and routes
  of applications, while no Python file (for the routes: nor JavaScript or TypeScript file) changes (any of them may
  configure a code location or mount a router).

Cross-module linking and graph building are cheap and always run on the complete set of results.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

from lineage_scanner.analysis.code.application import ApplicationIndex
from lineage_scanner.analysis.code.dagster_io import DagsterIndex
from lineage_scanner.analysis.code.modules import ModuleIndex
from lineage_scanner.analysis.sql.catalog import SchemaCatalog
from lineage_scanner.cache import codec
from lineage_scanner.cache.keys import (
    cache_file,
    content_digest,
    context_fingerprint,
    default_cache_dir,
    digest,
    file_key,
)
from lineage_scanner.cache.store import CacheStore, FileRow
from lineage_scanner.cache.trace import Trace, verify
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import ExtractionResult
from lineage_scanner.facts import RepositoryFacts
from lineage_scanner.schemas.collector import SchemaCollection

SCHEMAS: Final = "schemas"
DAGSTER: Final = "dagster"
APPLICATION: Final = "application"


@dataclass(frozen=True, slots=True)
class CacheStats:
    path: str
    reused: int = 0
    extracted: int = 0
    schemas_reused: bool = False


@dataclass(slots=True)
class _Pending:
    rows: list[FileRow] = field(default_factory=list)
    facts: list[tuple[str, str, bytes]] = field(default_factory=list)


class ScanCache:
    """Facade over the store: which files can be reused, and what to remember for the next scan."""

    def __init__(self, store: CacheStore, context: str) -> None:
        self._store = store
        self._context = context
        self._digests: dict[str, str] = {}
        self._pending = _Pending()
        self._reused = 0
        self._schemas_reused = False

    @classmethod
    def open(cls, config: ScanConfig, root: Path, project: str) -> ScanCache:
        directory = config.cache_dir or default_cache_dir()
        return cls(CacheStore(cache_file(directory, root)), context_fingerprint(config, project))

    @property
    def path(self) -> Path:
        return self._store.path

    @property
    def stats(self) -> CacheStats:
        return CacheStats(str(self.path), self._reused, len(self._pending.rows), self._schemas_reused)

    def index(self, files: Iterable[SourceFile]) -> None:
        """Hash every file's content (once per scan)."""
        self._digests = {file.relative_path: content_digest(file.path) for file in files}

    # -------------------------------------------------------------- schemas
    def schema_key(self, relevant: Sequence[SourceFile], external: Iterable[Path], schema_files: Iterable[Path]) -> str:
        parts = [self._context]
        parts.extend(f"{f.relative_path}={self._digests.get(f.relative_path, '')}" for f in relevant)
        parts.extend(f"schema:{path}={content_digest(path)}" for path in schema_files)
        parts.extend(f"external:{path}={_stat(path)}" for path in external)
        return digest(*parts)

    def schemas(self, key: str) -> SchemaCollection | None:
        payload = self._store.fact(SCHEMAS, key)
        if payload is None:
            return None
        try:
            relations, diagnostics = codec.loads(payload)
        except (codec.CodecError, ValueError, TypeError):
            return None
        self._schemas_reused = True
        return SchemaCollection(SchemaCatalog(relations), tuple(diagnostics))

    def remember_schemas(self, key: str, collection: SchemaCollection) -> None:
        payload = codec.dumps((tuple(collection.catalog), collection.diagnostics))
        self._pending.facts.append((SCHEMAS, key, payload))

    # ------------------------------------------------- Dagster, applications
    def modules_key(self, modules: Iterable[SourceFile]) -> str:
        return digest(self._context, *(f"{f.relative_path}={self._digests.get(f.relative_path, '')}" for f in modules))

    def dagster(self, key: str) -> DagsterIndex | None:
        payload = self._store.fact(DAGSTER, key)
        if payload is None:
            return None
        try:
            return DagsterIndex(codec.loads(payload))
        except (codec.CodecError, ValueError, TypeError):
            return None

    def remember_dagster(self, key: str, index: DagsterIndex) -> None:
        self._pending.facts.append((DAGSTER, key, codec.dumps(index.entries)))

    def application(self, key: str, paths: Iterable[str]) -> ApplicationIndex | None:
        payload = self._store.fact(APPLICATION, key)
        if payload is None:
            return None
        try:
            return ApplicationIndex(ModuleIndex.from_paths(paths), *codec.loads(payload))
        except (codec.CodecError, ValueError, TypeError, AttributeError):
            return None

    def remember_application(self, key: str, index: ApplicationIndex) -> None:
        self._pending.facts.append((APPLICATION, key, codec.dumps(index.entries)))

    # ---------------------------------------------------------------- files
    def partition(
        self, files: Sequence[SourceFile], facts: RepositoryFacts
    ) -> tuple[dict[str, ExtractionResult], list[SourceFile]]:
        """Results that can be reused, and the files that must be extracted."""
        stored = self._store.files()
        candidates = [
            file.relative_path
            for file in files
            if (entry := stored.get(file.relative_path)) is not None
            and entry.key == self._key(file)
            and verify(entry.trace, facts)
        ]
        reused: dict[str, ExtractionResult] = {}
        for path, payload in self._store.payloads(candidates).items():
            try:
                result = codec.loads(payload)
            except codec.CodecError:
                continue
            if isinstance(result, ExtractionResult):
                reused[path] = result
        self._reused = len(reused)
        return reused, [file for file in files if file.relative_path not in reused]

    def remember(self, file: SourceFile, result: ExtractionResult, trace: Trace) -> None:
        if not self._digests.get(file.relative_path):
            return  # unreadable when hashed: nothing reliable to key on
        payload = codec.dumps(result)
        self._pending.rows.append(FileRow(file.relative_path, self._key(file), trace, payload))

    def save(self, files: Iterable[SourceFile]) -> None:
        """Persist what this scan learned; forget files that no longer exist."""
        self._store.save(self._pending.rows, self._pending.facts, keep=(file.relative_path for file in files))

    def _key(self, file: SourceFile) -> str:
        return file_key(
            self._context, file.relative_path, file.language.value, self._digests.get(file.relative_path, "")
        )


def _stat(path: Path) -> str:
    """Files outside the scan (dbt artifacts, seeds) can be large: size and modification time stand for content."""
    try:
        stat = path.stat()
    except OSError:
        return "missing"
    return f"{stat.st_size}:{stat.st_mtime_ns}"
