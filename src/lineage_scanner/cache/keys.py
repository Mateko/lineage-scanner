"""Cache keys: what, besides a file's own content, determines its extraction result."""

from __future__ import annotations

import hashlib
import os
import sys
from collections.abc import Iterable
from functools import cache
from importlib.metadata import PackageNotFoundError, distributions, entry_points, version
from pathlib import Path
from typing import Final

import lineage_scanner
from lineage_scanner.config import ScanConfig

CACHE_FORMAT: Final = 1
PLUGIN_GROUPS: Final = (
    "lineage_scanner.rules",
    "lineage_scanner.extractors",
    "lineage_scanner.schema_providers",
)
_OUTSIDE_EXTRACTION: Final = frozenset(
    {
        "areas_file",  # how the Entitix import file is divided
        # discovery decides *which* files are scanned, not what a file yields
        "include",
        "exclude",
        "respect_gitignore",
        "max_file_size_kb",
        "follow_symlinks",
        # graph-level, applied after extraction
        "infer_cooccurrence",
        "min_confidence",
        "workers",
        "cache",
        "cache_dir",
        # contents are fingerprinted separately (rules) or reach files only through traced facts (schemas)
        "rule_files",
        "schema_files",
    }
)


def digest(*parts: str | bytes) -> str:
    hasher = hashlib.blake2b(digest_size=16)
    for part in parts:
        hasher.update(part.encode() if isinstance(part, str) else part)
        hasher.update(b"\x1f")
    return hasher.hexdigest()


def content_digest(path: Path) -> str:
    """Digest of a file's bytes ("" when it cannot be read: such files are never cached)."""
    try:
        return hashlib.blake2b(path.read_bytes(), digest_size=16).hexdigest()
    except OSError:
        return ""


def file_key(context: str, relative_path: str, language: str, content: str) -> str:
    return digest(context, relative_path, language, content)


def context_fingerprint(config: ScanConfig, project: str) -> str:
    """Everything a file's extraction depends on besides its content and the traced facts."""
    settings = config.model_dump(mode="json", exclude=set(_OUTSIDE_EXTRACTION))
    rules = [f"{path}:{content_digest(Path(path))}" for path in config.rule_files]
    plugins = _plugins() if config.load_plugins else ()
    return digest(
        str(CACHE_FORMAT),
        code_fingerprint(),
        environment_fingerprint(),
        project,
        repr(sorted(settings.items())),
        *rules,
        *plugins,
    )


@cache
def code_fingerprint() -> str:
    """The scanner's own source: any code change invalidates the cache, released or not."""
    package = Path(lineage_scanner.__file__).parent
    hasher = hashlib.blake2b(lineage_scanner.__version__.encode(), digest_size=16)
    for source in sorted(package.rglob("*.py")):
        hasher.update(source.relative_to(package).as_posix().encode())
        hasher.update(source.read_bytes())
    return hasher.hexdigest()


@cache
def environment_fingerprint() -> str:
    """Interpreter and the libraries whose behaviour shapes results (SQL parser, tree-sitter grammars)."""
    names = sorted(
        f"{dist.metadata['Name']}=={dist.version}"
        for dist in distributions()
        if (dist.metadata["Name"] or "").lower().replace("_", "-").startswith(("sqlglot", "tree-sitter"))
    )
    return digest(sys.version, *names)


def _plugins() -> Iterable[str]:
    for group in PLUGIN_GROUPS:
        for entry in sorted(entry_points(group=group), key=lambda e: e.name):
            dist = entry.dist.name if entry.dist else ""
            try:
                dist_version = version(dist) if dist else ""
            except PackageNotFoundError:
                dist_version = ""
            yield f"{group}:{entry.name}={entry.value}@{dist}=={dist_version}"


def default_cache_dir() -> Path:
    """The per-user cache directory (``$XDG_CACHE_HOME``, ``~/.cache`` or ``%LOCALAPPDATA%``)."""
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return Path(base) / "lineage-scanner" / "Cache"
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Caches" / "lineage-scanner"
    return Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "lineage-scanner"


def cache_file(directory: Path, root: Path) -> Path:
    """One database per scanned repository."""
    name = root.resolve().name or "root"
    return directory / f"{name}-{digest(str(root.resolve()))[:12]}.sqlite3"
