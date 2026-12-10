"""Declarative detection rules.

A :class:`CallRule` says: *when a call whose (normalised) callee matches one
of these glob patterns is found, the dataset identifier is given by this
template over its arguments, and the access mode is decided by this
strategy*. Rules are plain data, so new libraries are supported by adding
rules (Python, YAML or entry-point plugins) - the engine never changes
(Open/Closed principle).

Target template syntax: literal text plus ``{spec}`` placeholders, where a
spec is a ``|``-separated list of alternatives tried in order:

* ``0``, ``1`` ... positional argument,
* ``name`` keyword argument (case-insensitive),
* ``^0`` positional argument of the receiver call (``Path("x").read_text()``),
* ``*`` the first argument whose value passes the rule's filter.

Examples: ``"{filepath_or_buffer|0}"``, ``"s3://{Bucket|0}/{Key|1}"``.
"""

from __future__ import annotations

import fnmatch
import re
from dataclasses import dataclass, field
from enum import StrEnum

from lineage_scanner.domain.models import Confidence, DatasetKind


class ValueFilter(StrEnum):
    """Constraint the resolved value must satisfy for the rule to fire."""

    ANY = "any"
    URL = "url"  # absolute URL (http, https, ws, ftp, grpc)
    URL_OR_PATH = "url_or_path"  # absolute URL or "/api/..." style path
    URI = "uri"  # any URI / JDBC / connection string
    PATH = "path"  # something that looks like a file path or URI
    SQL = "sql"  # looks like a SQL statement
    SQL_OR_TABLE = "sql_or_table"
    TABLE = "table"
    ROUTE = "route"  # server-side route such as "/api/orders/{id}"
    DATA_FILE = "data_file"  # has a data-file extension or an object-store / file URI


class ModeStrategy(StrEnum):
    READ = "read"
    WRITE = "write"
    READ_WRITE = "read_write"
    REFERENCE = "reference"
    FILE_MODE = "file_mode"  # open()-style "r" / "w" / "a" argument
    HTTP_METHOD = "http_method"  # from the callee name or a method argument
    SQL = "sql"  # derived from SQL analysis of the value


class Priority:
    """Rules of the highest matching priority tier win."""

    SPECIFIC = 100
    NORMAL = 50
    GENERIC = 10


@dataclass(frozen=True, slots=True)
class CallRule:
    id: str
    patterns: tuple[str, ...]
    kind: DatasetKind
    mode: ModeStrategy = ModeStrategy.READ
    target: str = "{0}"
    filter: ValueFilter = ValueFilter.ANY
    system: str | None = None
    namespace: str | None = None
    mode_arg: str | None = None
    default_value: str | None = None
    languages: frozenset[str] = frozenset()
    vendor: str | None = None
    description: str = ""
    priority: int = Priority.NORMAL
    confidence: float = Confidence.HIGH
    role: str | None = None
    _compiled: re.Pattern[str] | None = field(default=None, init=False, repr=False, compare=False)

    def applies_to(self, language: str) -> bool:
        return not self.languages or language in self.languages

    def matches(self, callee: str) -> bool:
        return bool(self.regex.match(callee))

    @property
    def regex(self) -> re.Pattern[str]:
        compiled = self._compiled
        if compiled is None:
            compiled = compile_patterns(self.patterns)
            object.__setattr__(self, "_compiled", compiled)
        return compiled


@dataclass(frozen=True, slots=True)
class AssignmentRule:
    """Declarations such as ``__tablename__ = "trades"`` or ``cmd.CommandText = "..."``.

    ``targets`` are glob patterns matched against the last segment of the
    assigned name (case-insensitive).
    """

    id: str
    targets: tuple[str, ...]
    kind: DatasetKind
    mode: ModeStrategy = ModeStrategy.REFERENCE
    system: str | None = None
    languages: frozenset[str] = frozenset()
    description: str = ""
    confidence: float = Confidence.HIGH
    _compiled: re.Pattern[str] | None = field(default=None, init=False, repr=False, compare=False)

    def applies_to(self, language: str) -> bool:
        return not self.languages or language in self.languages

    def matches(self, target: str) -> bool:
        compiled = self._compiled
        if compiled is None:
            compiled = compile_patterns(self.targets)
            object.__setattr__(self, "_compiled", compiled)
        return bool(compiled.match(target.rsplit(".", 1)[-1]))


def compile_patterns(patterns: tuple[str, ...]) -> re.Pattern[str]:
    """Combine glob patterns into one case-insensitive regex."""
    alternatives = "|".join(f"(?:{fnmatch.translate(p)})" for p in patterns)
    return re.compile(alternatives or r"(?!)", re.IGNORECASE)
