"""Cheap heuristics deciding whether a string literal is SQL."""

from __future__ import annotations

import re
from typing import Final

_LEADING_NOISE: Final = r"^\s*(?:--[^\n]*\n\s*|/\*.*?\*/\s*|\(\s*)*"
_START: Final = re.compile(
    _LEADING_NOISE + r"(?P<kw>select|with|insert|update|delete|merge|create|replace|copy|unload|truncate|alter"
    r"|drop|upsert|from)\b",
    re.IGNORECASE | re.DOTALL,
)
_STRUCTURE: Final[dict[str, re.Pattern[str]]] = {
    "select": re.compile(r"\bfrom\s+[\w\"`\[{@$(]", re.IGNORECASE),
    "with": re.compile(r"\bas\s*\(.*\bselect\b", re.IGNORECASE | re.DOTALL),
    "insert": re.compile(r"\binto\s+[\w\"`\[{@$]|\boverwrite\b", re.IGNORECASE),
    "upsert": re.compile(r"\binto\s+[\w\"`\[{@$]", re.IGNORECASE),
    "update": re.compile(r"\bset\b", re.IGNORECASE),
    "delete": re.compile(r"\bfrom\s+[\w\"`\[{@$]", re.IGNORECASE),
    "merge": re.compile(r"\binto\b.*\busing\b", re.IGNORECASE | re.DOTALL),
    "create": re.compile(r"\b(?:table|view|materialized\s+view|stage|stream|dynamic\s+table)\b", re.IGNORECASE),
    "replace": re.compile(r"\b(?:into|table|view)\b", re.IGNORECASE),
    "copy": re.compile(r"\b(?:into|from|to)\b", re.IGNORECASE),
    "unload": re.compile(r"\bto\b", re.IGNORECASE),
    "truncate": re.compile(r"\btable\b|^\s*truncate\s+[\w\"`\[]", re.IGNORECASE),
    "alter": re.compile(r"\btable\b", re.IGNORECASE),
    "drop": re.compile(r"\b(?:table|view)\b", re.IGNORECASE),
    "from": re.compile(r"^\s*from\s+[\w.\"`]+\s+(?:select|\|>)", re.IGNORECASE),
}
_STRICT_SIGNAL: Final = re.compile(
    r"[*,=()]|\w\.\w|\bjoin\b|\bwhere\b|\bgroup\s+by\b|\border\s+by\b|\bvalues\b|\blimit\b",
    re.IGNORECASE,
)
_PROSE_ENDING: Final = re.compile(r"[.!?:]\s*$")


def looks_like_sql(text: str, *, strict: bool = False) -> bool:
    """Return ``True`` when ``text`` plausibly contains a SQL statement.

    ``strict`` is used for free-floating literals (no call-site context) and
    additionally rejects English prose such as "Select a file from the list.".
    """
    if len(text) < 8:
        return False
    match = _START.match(text)
    if not match:
        return False
    keyword = match.group("kw")
    if not _STRUCTURE[keyword.lower()].search(text):
        return False
    if not strict:
        return True
    if _PROSE_ENDING.search(text) and not text.rstrip().endswith(";"):
        return keyword.isupper()
    return keyword.isupper() or bool(_STRICT_SIGNAL.search(text))
