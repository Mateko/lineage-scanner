"""Secret redaction.

The scanner must never leak credentials it finds in code (connection strings,
tokens, passwords) into its reports. Every evidence snippet passes through
:func:`redact` before it is stored on a domain object.
"""

from __future__ import annotations

import re
from typing import Final

_MASK: Final = "***"

_PATTERNS: Final[tuple[tuple[re.Pattern[str], str], ...]] = (
    # scheme://user:password@host  ->  scheme://***@host
    (re.compile(r"(?P<scheme>[a-zA-Z][\w+.\-]*://)[^/\s:@'\"]+:[^/\s@'\"]*@"), rf"\g<scheme>{_MASK}@"),
    # Go MySQL DSN user:password@tcp(host)
    (re.compile(r"\b[\w.\-]+:[^\s@'\"/]+@(?=tcp\(|unix\()"), f"{_MASK}@"),
    # key=value style secrets (ODBC, JDBC params, env files, CLI flags)
    (
        re.compile(
            r"(?i)(?P<key>\b(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key"
            r"|secret[_-]?key|client[_-]?secret|auth[_-]?token|private[_-]?key)\b"
            r"[\"']?\s*[=:]\s*)(?P<q>[\"']?)[^\s;&,'\"]+"
        ),
        rf"\g<key>\g<q>{_MASK}",
    ),
    # Authorization headers
    (re.compile(r"(?i)(?P<p>\b(?:bearer|basic)\s+)[A-Za-z0-9._~+/=\-]{8,}"), rf"\g<p>{_MASK}"),
    # Well known token formats (AWS access keys, GitHub tokens, Slack tokens)
    (re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), _MASK),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{30,}\b"), _MASK),
    (re.compile(r"\bxox[abposr]-[A-Za-z0-9\-]{10,}\b"), _MASK),
)

_MAX_EVIDENCE: Final = 240


def redact(text: str) -> str:
    """Mask credentials inside ``text``."""
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def evidence(text: str, limit: int = _MAX_EVIDENCE) -> str:
    """Produce a short, single-line and redacted evidence snippet."""
    snippet = " ".join(text.split())
    if len(snippet) > limit:
        snippet = snippet[: limit - 1] + "…"
    return redact(snippet)
