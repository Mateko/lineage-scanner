"""Tiny DSL keeping the built-in rule catalog terse and readable."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import replace

from lineage_scanner.analysis.code.rules.model import (
    AssignmentRule,
    CallRule,
    ModeStrategy,
    Priority,
    ValueFilter,
)
from lineage_scanner.domain.models import Confidence, DatasetKind

K = DatasetKind
M = ModeStrategy
F = ValueFilter
P = Priority

READ = M.READ
WRITE = M.WRITE
RW = M.READ_WRITE
REF = M.REFERENCE
SQL = M.SQL
FILE_MODE = M.FILE_MODE
HTTP = M.HTTP_METHOD

FILE_TARGET = "{filepath_or_buffer|path|path_or_buf|io|source|file|filename|fname|uri|urlpath|0}"


def rule(
    rule_id: str,
    patterns: str | Iterable[str],
    kind: DatasetKind,
    mode: ModeStrategy = M.READ,
    target: str = "{0}",
    *,
    filter: ValueFilter = F.ANY,  # noqa: A002 - domain vocabulary
    system: str | None = None,
    namespace: str | None = None,
    mode_arg: str | None = None,
    default: str | None = None,
    languages: Iterable[str] = (),
    vendor: str | None = None,
    priority: int = P.NORMAL,
    confidence: float = Confidence.HIGH,
    role: str | None = None,
    description: str = "",
) -> CallRule:
    return CallRule(
        id=rule_id,
        patterns=(patterns,) if isinstance(patterns, str) else tuple(patterns),
        kind=kind,
        mode=mode,
        target=target,
        filter=filter,
        system=system,
        namespace=namespace,
        mode_arg=mode_arg,
        default_value=default,
        languages=frozenset(languages),
        vendor=vendor,
        priority=priority,
        confidence=confidence,
        role=role,
        description=description,
    )


def scoped(languages: Iterable[str], rules: Iterable[CallRule]) -> tuple[CallRule, ...]:
    """Restrict rules without an explicit language list to ``languages``."""
    allowed = frozenset(languages)
    return tuple(r if r.languages else replace(r, languages=allowed) for r in rules)


def methods(*names: str, prefixes: Iterable[str] = ("*.",), bare: bool = False) -> tuple[str, ...]:
    """Expand method names into glob patterns: ``methods("read_csv")`` -> ``*.read_csv``."""
    patterns = [f"{prefix}{name}" for name in names for prefix in prefixes]
    if bare:
        patterns.extend(names)
    return tuple(patterns)


def assignment(
    rule_id: str,
    targets: Iterable[str],
    kind: DatasetKind,
    mode: ModeStrategy = M.REFERENCE,
    *,
    system: str | None = None,
    languages: Iterable[str] = (),
    confidence: float = Confidence.HIGH,
    description: str = "",
) -> AssignmentRule:
    return AssignmentRule(
        id=rule_id,
        targets=tuple(targets),
        kind=kind,
        mode=mode,
        system=system,
        languages=frozenset(languages),
        confidence=confidence,
        description=description,
    )


__all__ = [
    "FILE_MODE",
    "FILE_TARGET",
    "HTTP",
    "READ",
    "REF",
    "RW",
    "SQL",
    "WRITE",
    "AssignmentRule",
    "CallRule",
    "F",
    "K",
    "M",
    "P",
    "assignment",
    "methods",
    "rule",
    "scoped",
]
