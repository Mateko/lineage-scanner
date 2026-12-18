"""The words names are made of, to compare a table, a field and a folder that are about one thing."""

from __future__ import annotations

import re
from typing import Final

ACRONYMS: Final = frozenset({
    "api", "sql", "etl", "elt", "db", "ui", "http", "https", "s3", "aws", "gcp", "gcs", "dbt", "csv", "json",
    "xml", "id", "ai", "ml", "url", "io", "fx", "pnl", "kpi", "crm", "erp", "cli", "dag", "ddl", "dml", "dq",
    "sdk", "jwt", "rbac", "mdm", "rest", "grpc", "kyc", "aml", "og", "seo", "pdf", "orm",
})  # fmt: skip
_WORDS: Final = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+|\d+")


def words(name: str) -> tuple[str, ...]:
    """The words of an identifier, lower-cased: ``orderItems`` and ``order_items`` are *order, items*."""
    return tuple(word.lower() for word in _WORDS.findall(name))


def singular(word: str) -> str:
    """An English noun in the singular, by its ending: ``orders`` is *order*, ``policies`` *policy*."""
    if word.endswith("ies") and len(word) > 4:
        return f"{word[:-3]}y"
    if word.endswith(("sses", "shes", "ches", "xes")):
        return word[:-2]
    return word[:-1] if word.endswith("s") and not word.endswith(("ss", "us", "is")) and len(word) > 2 else word
