"""Repository traversal honouring ``.gitignore`` files and include/exclude globs."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Final

import pathspec

from lineage_scanner.discovery.languages import Language, detect_language

DEFAULT_EXCLUDES: Final = (
    ".git/", ".hg/", ".svn/", "node_modules/", ".venv/", "venv/", "env/", "__pycache__/",
    ".mypy_cache/", ".pytest_cache/", ".ruff_cache/", ".tox/", ".nox/", ".idea/", ".vscode/",
    "dist/", "build/", "target/", "out/", ".gradle/", ".terraform/", "vendor/", "site-packages/",
    ".ipynb_checkpoints/", "*.min.js", "*.bundle.js", "*.map", "package-lock.json",
    "yarn.lock", "pnpm-lock.yaml", "poetry.lock", "uv.lock", "Cargo.lock", "go.sum",
    "composer.lock", "Gemfile.lock",
    "lineage-report/",  # the reports of an earlier scan (the default output directory)
    ".lineage-areas.yml",  # lineage_scanner.areas: names entities, uses none
)  # fmt: skip

_BINARY_PROBE_BYTES: Final = 8192


_TEST_DIRS: Final = frozenset({"test", "tests", "testing", "__tests__", "e2e", "cypress"})
_SAMPLE_DIRS: Final = frozenset({
    "demo", "demos", "fixtures", "__fixtures__", "mocks", "__mocks__", "stories", "storybook", ".storybook",
})  # fmt: skip
_SAMPLE_FILES: Final = re.compile(
    r"^(?:[\w.-]+\.(?:stories|mocks?)\.[cm]?[jt]sx?|(?:\w+_)?seed(?:s|er|ing)?(?:[_-]\w+)*\.(?:py|rb|php|[cm]?[jt]s))$"
)
MIGRATION_DIRS: Final = frozenset({
    "migrations", "migration", "migrate", "versions", "revisions", "changelog", "changelogs",
})  # fmt: skip
_MIGRATION_FILES: Final = re.compile(r"(?:[vur]?\d|r__|[0-9a-f]{8,}_|.*migrat)", re.IGNORECASE)
_TEST_FILES: Final = re.compile(
    r"^(?:test_\w*\.py|\w+_test\.(?:py|go)|conftest\.py|\w+_spec\.rb|[\w.-]+\.(?:test|spec)\.[cm]?[jt]sx?"
    r"|\w+Tests?\.(?:java|kt|scala|cs))$"
)


def is_test_path(path: str) -> bool:
    """A file of the tests of a code base, by the conventions of pytest, Go, Jest, Vitest, Playwright, JUnit."""
    pure = PurePosixPath(path.replace("\\", "/"))
    return bool(_TEST_FILES.match(pure.name)) or any(part.lower() in _TEST_DIRS for part in pure.parts[:-1])


def is_sample_path(path: str) -> bool:
    """A file of the demos, fixtures, mocks, seeds or stories of a code base: data it shows or fakes, not uses."""
    pure = PurePosixPath(path.replace("\\", "/"))
    return bool(_SAMPLE_FILES.match(pure.name)) or any(part.lower() in _SAMPLE_DIRS for part in pure.parts[:-1])


def is_migration_path(path: str) -> bool:
    """A step of the history of a database schema: Alembic, Django, Rails, Flyway, golang-migrate and the like."""
    pure = PurePosixPath(path.replace("\\", "/"))
    return bool(_MIGRATION_FILES.match(pure.name)) and any(p.lower() in MIGRATION_DIRS for p in pure.parts[:-1])


@dataclass(frozen=True, slots=True)
class SourceFile:
    """A file selected for scanning."""

    path: Path
    relative_path: str
    language: Language
    size: int

    def read_text(self) -> str:
        return self.path.read_text(encoding="utf-8", errors="replace")

    @property
    def root(self) -> Path:
        """The directory the file was discovered from (``relative_path`` is relative to it)."""
        depth = len(PurePosixPath(self.relative_path).parts)
        return self.path.parents[depth - 1] if depth else self.path


@dataclass(frozen=True, slots=True)
class DiscoveryOptions:
    include: Sequence[str] = ()
    exclude: Sequence[str] = ()
    respect_gitignore: bool = True
    max_file_size: int = 2 * 1024 * 1024
    follow_symlinks: bool = False
    default_excludes: Sequence[str] = field(default=DEFAULT_EXCLUDES)


class FileDiscovery:
    """Walks a directory tree and yields :class:`SourceFile` objects.

    Nested ``.gitignore`` files are applied relative to the directory that
    contains them, mirroring git's own behaviour closely enough for scanning.
    """

    def __init__(self, options: DiscoveryOptions | None = None) -> None:
        self._options = options or DiscoveryOptions()
        self._include = pathspec.GitIgnoreSpec.from_lines(self._options.include) if self._options.include else None
        self._exclude = pathspec.GitIgnoreSpec.from_lines([*self._options.default_excludes, *self._options.exclude])

    def discover(self, root: Path) -> Iterator[SourceFile]:
        root = root.resolve()
        if root.is_file():
            source = self._to_source_file(root, root.parent)
            if source is not None:
                yield source
            return
        ignore_stack: list[tuple[str, pathspec.GitIgnoreSpec]] = []
        for directory, dirnames, filenames in os.walk(root, followlinks=self._options.follow_symlinks):
            current = Path(directory)
            relative_dir = current.relative_to(root).as_posix()
            relative_dir = "" if relative_dir == "." else relative_dir
            ignore_stack = [(base, spec) for base, spec in ignore_stack if _is_within(relative_dir, base)]
            if self._options.respect_gitignore:
                spec = _load_gitignore(current / ".gitignore")
                if spec is not None:
                    ignore_stack.append((relative_dir, spec))
            dirnames[:] = sorted(
                d for d in dirnames if not self._is_ignored(_join(relative_dir, d) + "/", ignore_stack)
            )
            for filename in sorted(filenames):
                relative = _join(relative_dir, filename)
                if self._is_ignored(relative, ignore_stack):
                    continue
                if self._include is not None and not self._include.match_file(relative):
                    continue
                source = self._to_source_file(current / filename, root)
                if source is not None:
                    yield source

    def _is_ignored(self, relative: str, ignore_stack: list[tuple[str, pathspec.GitIgnoreSpec]]) -> bool:
        if self._exclude.match_file(relative):
            return True
        for base, spec in ignore_stack:
            local = relative[len(base) + 1 :] if base else relative
            if spec.match_file(local):
                return True
        return False

    def _to_source_file(self, path: Path, root: Path) -> SourceFile | None:
        try:
            if path.is_symlink() and not self._options.follow_symlinks:
                return None
            size = path.stat().st_size
            if size == 0 or size > self._options.max_file_size:
                return None
            with path.open("rb") as handle:
                head = handle.read(_BINARY_PROBE_BYTES)
        except OSError:
            return None
        if b"\x00" in head:
            return None
        first_line = head.split(b"\n", 1)[0].decode("utf-8", errors="ignore")
        language = detect_language(path, first_line)
        if language is None:
            return None
        relative = path.relative_to(root).as_posix() if path != root else path.name
        return SourceFile(path=path, relative_path=relative, language=language, size=size)


def _load_gitignore(path: Path) -> pathspec.GitIgnoreSpec | None:
    if not path.is_file():
        return None
    try:
        return pathspec.GitIgnoreSpec.from_lines(path.read_text(encoding="utf-8", errors="ignore").splitlines())
    except (OSError, ValueError):
        return None


def _join(base: str, name: str) -> str:
    return f"{base}/{name}" if base else name


def _is_within(path: str, base: str) -> bool:
    return not base or path == base or path.startswith(base + "/")
