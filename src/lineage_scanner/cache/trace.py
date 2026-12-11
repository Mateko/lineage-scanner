"""Dependency traces: which shared facts a file's extraction consulted, and what they answered.

Extracting a file depends on its content and on two facts computed from the *whole* repository: the schema
catalog (``SELECT *`` expansion, column lineage) and the module index (cross-module calls). Hashing those
facts into every cache key would invalidate every file whenever one table or module changes. Instead the
facts are wrapped in recording proxies; each query and a digest of its answer form the file's
:class:`Trace`. A cached result is reused when re-asking the same queries of today's facts gives the same
answers - *verifying traces*, the scheme of Shake and Ninja ("Build Systems a la Carte"), with early cutoff at
the granularity of a single relation or import.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Final

from lineage_scanner.analysis.code.modules import ModuleResolver
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaLookup

SCHEMA: Final = "schema"
MODULE: Final = "module"

type Trace = tuple[tuple[str, str, str], ...]
"""``(fact, query, answer digest)`` triples, sorted."""


class Recorder:
    """Collects the queries made while one file is extracted (one recorder per process)."""

    __slots__ = ("_queries",)

    def __init__(self) -> None:
        self._queries: dict[tuple[str, str], str] = {}

    def record(self, fact: str, query: str, answer: str) -> None:
        self._queries[(fact, query)] = answer

    def take(self) -> Trace:
        """The trace recorded since the previous call (and start a new one)."""
        trace = tuple(sorted((fact, query, answer) for (fact, query), answer in self._queries.items()))
        self._queries.clear()
        return trace


class TracedCatalog:
    """A :class:`SchemaLookup` that records every lookup."""

    __slots__ = ("_catalog", "_recorder")

    def __init__(self, catalog: SchemaLookup, recorder: Recorder) -> None:
        self._catalog = catalog
        self._recorder = recorder

    def lookup(self, name: str) -> RelationSchema | None:
        relation = self._catalog.lookup(name)
        self._recorder.record(SCHEMA, name, relation_digest(relation))
        return relation


class TracedModules:
    """A :class:`ModuleResolver` that records every resolution."""

    __slots__ = ("_modules", "_recorder")

    def __init__(self, modules: ModuleResolver, recorder: Recorder) -> None:
        self._modules = modules
        self._recorder = recorder

    def resolve_callee(self, callee: str, importer: str | None = None) -> str | None:
        target = self._modules.resolve_callee(callee, importer)
        self._recorder.record(MODULE, _module_query(callee, importer), target or "")
        return target


def relation_digest(relation: RelationSchema | None) -> str:
    """What a lookup answered, as far as extraction can observe it (the name found and its columns)."""
    if relation is None:
        return ""
    text = "\x1f".join((relation.name, *relation.columns))
    return hashlib.blake2b(text.encode(), digest_size=12).hexdigest()


def verify(trace: Iterable[tuple[str, str, str]], catalog: SchemaLookup, modules: ModuleResolver | None) -> bool:
    """Would the same queries get the same answers from today's facts?"""
    for fact, query, answer in trace:
        if fact == SCHEMA:
            current = relation_digest(catalog.lookup(query))
        elif fact == MODULE and modules is not None:
            callee, _, importer = query.partition("\x00")
            current = modules.resolve_callee(callee, importer or None) or ""
        else:
            return False
        if current != answer:
            return False
    return True


def _module_query(callee: str, importer: str | None) -> str:
    return f"{callee}\x00{importer or ''}"
