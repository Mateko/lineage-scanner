"""Dependency traces: which shared facts a file's extraction consulted, and what they answered.

Extracting a file depends on its content and on facts computed from the *whole* repository
(:class:`~lineage_scanner.facts.RepositoryFacts`): the schema catalog (``SELECT *`` expansion, column
lineage), the module index (cross-module calls) and Terraform module symbols (references across a module's
files, files read by ``file()``). Hashing those facts into every cache key would invalidate every file whenever
one table or module changes. Instead the facts are wrapped in recording proxies; each query and a digest of its
answer form the file's :class:`Trace`. A cached result is reused when re-asking the same queries of today's
facts gives the same answers - *verifying traces*, the scheme of Shake and Ninja ("Build Systems a la Carte"),
with early cutoff at the granularity of a single relation, import or Terraform symbol. The instances of a
Terraform module are a fact too: a new call of a child module elsewhere adds an instance to evaluate. So is the
storage of a Dagster asset: binding another IO manager re-extracts the files that name the asset. And so are the
models and routes of an application: renaming a table re-extracts the files that query its model.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Final

from lineage_scanner.analysis.code.application import ApplicationFacts, OrmModel, Returned, application_digest
from lineage_scanner.analysis.code.dagster_io import AssetStorage, DagsterStorage, storage_digest
from lineage_scanner.analysis.code.modules import ModuleResolver
from lineage_scanner.analysis.code.route import Route
from lineage_scanner.analysis.iac.terraform import ModuleInstance, TerraformSymbols, Value
from lineage_scanner.analysis.iac.terraform import digest as value_digest
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaLookup
from lineage_scanner.facts import RepositoryFacts, RepositoryFiles

SCHEMA: Final = "schema"
MODULE: Final = "module"
TERRAFORM: Final = "terraform"
INSTANCES: Final = "terraform-instances"
FILE: Final = "file"
LISTING: Final = "listing"
DAGSTER: Final = "dagster"
MODEL: Final = "orm-model"
ROUTES: Final = "routes"
RETURNS: Final = "returned-row"
REGISTERED: Final = "registered-routes"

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


class TracedFiles:
    """Repository files that record every file and directory listing they answer."""

    __slots__ = ("_files", "_recorder")

    def __init__(self, files: RepositoryFiles, recorder: Recorder) -> None:
        self._files = files
        self._recorder = recorder

    def read(self, path: str) -> str | None:
        content = self._files.read(path)
        self._recorder.record(FILE, path, _text_digest(content))
        return content

    def files(self, directory: str) -> tuple[str, ...]:
        names = self._files.files(directory)
        self._recorder.record(LISTING, directory, _text_digest("\n".join(names)))
        return names


class TracedTerraform:
    """:class:`TerraformSymbols` that record every module instance, symbol, file and listing they answer."""

    __slots__ = ("_recorder", "_symbols")

    def __init__(self, symbols: TerraformSymbols, recorder: Recorder) -> None:
        self._symbols = symbols
        self._recorder = recorder

    def instances(self, directory: str) -> tuple[ModuleInstance, ...]:
        found = self._symbols.instances(directory)
        self._recorder.record(INSTANCES, directory, _instances_digest(found))
        return found

    def symbol(self, module: str, address: str) -> Value:
        value = self._symbols.symbol(module, address)
        self._recorder.record(TERRAFORM, f"{module}\x00{address}", value_digest(value))
        return value

    def read(self, path: str) -> str | None:
        content = self._symbols.read(path)
        self._recorder.record(FILE, path, _text_digest(content))
        return content

    def files(self, directory: str) -> tuple[str, ...]:
        names = self._symbols.files(directory)
        self._recorder.record(LISTING, directory, _text_digest("\n".join(names)))
        return names


class TracedDagster:
    """A :class:`DagsterStorage` that records the storage of every asset it is asked about."""

    __slots__ = ("_recorder", "_storage")

    def __init__(self, storage: DagsterStorage, recorder: Recorder) -> None:
        self._storage = storage
        self._recorder = recorder

    def storage(self, key: str, path: str) -> tuple[AssetStorage, ...]:
        found = self._storage.storage(key, path)
        self._recorder.record(DAGSTER, f"{key}\x00{path}", storage_digest(found))
        return found


class TracedApplication:
    """:class:`ApplicationFacts` that record every model, the routes of every module and the row of every function
    they are asked about."""

    __slots__ = ("_application", "_recorder")

    def __init__(self, application: ApplicationFacts, recorder: Recorder) -> None:
        self._application = application
        self._recorder = recorder

    def model(self, name: str, importer: str) -> OrmModel | None:
        found = self._application.model(name, importer)
        self._recorder.record(MODEL, _module_query(name, importer), application_digest(found))
        return found

    def routes(self, module: str) -> tuple[Route, ...]:
        found = self._application.routes(module)
        self._recorder.record(ROUTES, module, application_digest(found))
        return found

    def returned(self, function: str, importer: str) -> Returned | None:
        found = self._application.returned(function, importer)
        self._recorder.record(RETURNS, _module_query(function, importer), application_digest(found))
        return found

    def registered(self, module: str) -> tuple[int, ...]:
        found = self._application.registered(module)
        self._recorder.record(REGISTERED, module, application_digest(found))
        return found


def traced(facts: RepositoryFacts, recorder: Recorder) -> RepositoryFacts:
    """``facts`` behind recording proxies."""
    return RepositoryFacts(
        catalog=TracedCatalog(facts.catalog, recorder) if facts.catalog is not None else None,
        modules=TracedModules(facts.modules, recorder) if facts.modules is not None else None,
        terraform=TracedTerraform(facts.terraform, recorder) if facts.terraform is not None else None,
        files=TracedFiles(facts.files, recorder) if facts.files is not None else None,
        dagster=TracedDagster(facts.dagster, recorder) if facts.dagster is not None else None,
        application=TracedApplication(facts.application, recorder) if facts.application is not None else None,
    )


def relation_digest(relation: RelationSchema | None) -> str:
    """What a lookup answered, as far as extraction can observe it (the name found and its columns)."""
    if relation is None:
        return ""
    text = "\x1f".join((relation.name, *relation.columns))
    return hashlib.blake2b(text.encode(), digest_size=12).hexdigest()


def verify(trace: Iterable[tuple[str, str, str]], facts: RepositoryFacts) -> bool:
    """Would the same queries get the same answers from today's facts?"""
    return all(_answer(fact, query, facts) == answer for fact, query, answer in trace)


def _answer(fact: str, query: str, facts: RepositoryFacts) -> str | None:
    """Today's answer digest; ``None`` when the fact is unavailable (the trace cannot verify)."""
    if fact == SCHEMA and facts.catalog is not None:
        return relation_digest(facts.catalog.lookup(query))
    if fact == MODULE and facts.modules is not None:
        callee, _, importer = query.partition("\x00")
        return facts.modules.resolve_callee(callee, importer or None) or ""
    if fact == TERRAFORM and facts.terraform is not None:
        module, _, address = query.partition("\x00")
        return value_digest(facts.terraform.symbol(module, address))
    if fact == INSTANCES and facts.terraform is not None:
        return _instances_digest(facts.terraform.instances(query))
    if fact == DAGSTER and facts.dagster is not None:
        key, _, path = query.partition("\x00")
        return storage_digest(facts.dagster.storage(key, path))
    if fact == MODEL and facts.application is not None:
        name, _, importer = query.partition("\x00")
        return application_digest(facts.application.model(name, importer))
    if fact == ROUTES and facts.application is not None:
        return application_digest(facts.application.routes(query))
    if fact == REGISTERED and facts.application is not None:
        return application_digest(facts.application.registered(query))
    if fact == RETURNS and facts.application is not None:
        function, _, importer = query.partition("\x00")
        return application_digest(facts.application.returned(function, importer))
    files = facts.files or facts.terraform
    if fact == FILE and files is not None:
        return _text_digest(files.read(query))
    if fact == LISTING and files is not None:
        return _text_digest("\n".join(files.files(query)))
    return None


def _instances_digest(instances: Iterable[ModuleInstance]) -> str:
    return _text_digest("\n".join(instance.key for instance in instances))


def _text_digest(content: str | None) -> str:
    if content is None:
        return ""
    return hashlib.blake2b(content.encode("utf-8", "replace"), digest_size=12).hexdigest()


def _module_query(callee: str, importer: str | None) -> str:
    return f"{callee}\x00{importer or ''}"
