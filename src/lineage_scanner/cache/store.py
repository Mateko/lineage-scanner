"""SQLite persistence for the scan cache (standard library, transactional, one file per repository)."""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from collections.abc import Iterable, Iterator
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from lineage_scanner.cache.trace import Trace

_LAYOUT: Final = 1
_SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS files (
    path TEXT PRIMARY KEY,
    key TEXT NOT NULL,
    trace TEXT NOT NULL,
    payload BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS facts (
    name TEXT NOT NULL,
    key TEXT NOT NULL,
    payload BLOB NOT NULL,
    used INTEGER NOT NULL,
    PRIMARY KEY (name, key)
);
"""
_FACT_VERSIONS: Final = 4
"""Snapshots kept per fact, so switching back and forth between branches stays cheap."""
_CHUNK: Final = 500
_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class StoredFile:
    key: str
    trace: Trace


@dataclass(frozen=True, slots=True)
class FileRow:
    path: str
    key: str
    trace: Trace
    payload: bytes


class CacheStore:
    """Rows of cached per-file results and whole-repository facts.

    Every failure (locked, corrupt or unwritable database) degrades to an empty cache: a cache must never
    make a scan fail.
    """

    def __init__(self, path: Path) -> None:
        self._path = path

    @property
    def path(self) -> Path:
        return self._path

    def files(self) -> dict[str, StoredFile]:
        """Key and trace of every cached file (payloads are loaded on demand)."""
        try:
            with closing(self._connect()) as connection:
                rows = connection.execute("SELECT path, key, trace FROM files").fetchall()
        except sqlite3.Error as error:
            self._discard(error)
            return {}
        return {path: StoredFile(key, _trace(trace)) for path, key, trace in rows}

    def payloads(self, paths: Iterable[str]) -> dict[str, bytes]:
        wanted = list(paths)
        found: dict[str, bytes] = {}
        try:
            with closing(self._connect()) as connection:
                for start in range(0, len(wanted), _CHUNK):
                    chunk = wanted[start : start + _CHUNK]
                    marks = ",".join("?" * len(chunk))
                    query = f"SELECT path, payload FROM files WHERE path IN ({marks})"  # noqa: S608 - placeholders only
                    found.update(connection.execute(query, chunk).fetchall())
        except sqlite3.Error as error:
            self._discard(error)
            return {}
        return found

    def fact(self, name: str, key: str) -> bytes | None:
        try:
            with closing(self._connect()) as connection, connection:
                row = connection.execute("SELECT payload FROM facts WHERE name = ? AND key = ?", (name, key)).fetchone()
                if row is not None:
                    connection.execute(
                        "UPDATE facts SET used = ? WHERE name = ? AND key = ?", (time.time_ns(), name, key)
                    )
        except sqlite3.Error as error:
            self._discard(error)
            return None
        return row[0] if row is not None else None

    def save(self, rows: Iterable[FileRow], facts: Iterable[tuple[str, str, bytes]], keep: Iterable[str]) -> None:
        """Upsert ``rows`` and ``facts`` and forget files that are no longer part of the repository."""
        keep_paths = set(keep)
        try:
            with closing(self._connect()) as connection, connection:
                connection.executemany(
                    "INSERT OR REPLACE INTO files (path, key, trace, payload) VALUES (?, ?, ?, ?)",
                    ((r.path, r.key, json.dumps(r.trace, separators=(",", ":")), r.payload) for r in rows),
                )
                now = time.time_ns()
                connection.executemany(
                    "INSERT OR REPLACE INTO facts (name, key, payload, used) VALUES (?, ?, ?, ?)",
                    ((name, key, payload, now + order) for order, (name, key, payload) in enumerate(facts)),
                )
                connection.execute(
                    "DELETE FROM facts WHERE rowid IN (SELECT rowid FROM facts AS f WHERE ? <= "
                    "(SELECT COUNT(*) FROM facts AS g WHERE g.name = f.name AND g.used > f.used))",
                    (_FACT_VERSIONS,),
                )
                stale = [p for (p,) in connection.execute("SELECT path FROM files") if p not in keep_paths]
                connection.executemany("DELETE FROM files WHERE path = ?", ((p,) for p in stale))
        except sqlite3.Error as error:
            _log.warning("scan cache not saved (%s): %s", self._path, error)

    def _connect(self) -> sqlite3.Connection:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self._path, timeout=30)
        try:
            (layout,) = connection.execute("PRAGMA user_version").fetchone()
            if layout != _LAYOUT:  # written by another version of the scanner: start over
                connection.executescript("DROP TABLE IF EXISTS files; DROP TABLE IF EXISTS facts;")
                connection.execute(f"PRAGMA user_version = {_LAYOUT}")
            connection.executescript(_SCHEMA)
        except BaseException:
            connection.close()  # never leak the handle: Windows cannot delete an open database
            raise
        return connection

    def _discard(self, error: sqlite3.Error) -> None:
        """A database that cannot be read is rebuilt from scratch on the next save."""
        _log.warning("scan cache unreadable, rebuilding (%s): %s", self._path, error)
        if isinstance(error, sqlite3.DatabaseError) and not isinstance(error, sqlite3.OperationalError):
            for path in _database_files(self._path):
                try:
                    path.unlink(missing_ok=True)
                except OSError:  # held open by a concurrent scan: rebuilt next time
                    _log.debug("cannot remove %s", path, exc_info=True)


def _trace(text: str) -> Trace:
    try:
        items = json.loads(text)
        return tuple((str(fact), str(query), str(answer)) for fact, query, answer in items)
    except (ValueError, TypeError):
        return (("invalid", "", ""),)  # never verifies


def _database_files(path: Path) -> Iterator[Path]:
    yield path
    for suffix in ("-journal", "-wal", "-shm"):
        yield path.with_name(path.name + suffix)
