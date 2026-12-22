"""What an endpoint and the tables behind it exchange, attribute by attribute.

Data-flow analysis says that rows of a table reach the response of an endpoint, or that a request reaches a table.
Between them the code copies by name - a response model reads the attributes of a row, ``User(**data.model_dump())``
sets columns from fields -, so names say which column is which attribute:

* the table the path ends with (``/shops/{id}/orders``: ``orders``), or else the one that has most of the attributes,
  is what the endpoint is about: a column and an attribute of one name are the same datum, however they are spelled
  (``created_at``, ``createdAt``);
* another table gives the attributes named after it: ``group_name`` is the ``name`` of ``user_groups``;
* a number or a list named after a table (``orders_count``, ``orders``) is of its rows: of its key;
* an attribute that only one table has is that table's, unless every table has such a column (``id``, ``name``).

Tables that exchange nothing - read to check a permission, written to keep a log - keep their flow without columns.
A column is mapped to one attribute, an attribute from one column.

Where the table a ``PUT`` or a ``DELETE`` changes is not seen in its handler (a helper loads the row), it is the one
the resource is: ``PUT /orders/{id}`` and ``DELETE /orders/{id}`` change what ``POST /orders`` creates or, where there
is none, what ``GET /orders/{id}`` returns. Such findings have the detector ``web.resource``.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Final

from lineage_scanner.analysis.code.dependencies import DEPENDENCY_DETECTOR
from lineage_scanner.analysis.code.modules import module_name
from lineage_scanner.analysis.code.route import Route
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import (
    SERVER_ROLE,
    Access,
    AccessMode,
    ColumnMapping,
    Confidence,
    Dataset,
    DatasetKind,
    Flow,
    SchemaField,
    TransformationType,
    freeze_attributes,
)
from lineage_scanner.naming import singular, words

_COMMON: Final = frozenset({
    "id", "name", "description", "status", "type", "kind", "code", "title", "notes", "comment", "created_at",
    "updated_at", "deleted_at", "created_by", "updated_by", "created_by_id", "updated_by_id", "user_id", "is_active",
    "organization_id", "tenant_id", "account_id", "position", "version", "value", "message",
})  # fmt: skip
"""Columns many tables have: that names match says little."""
_COMMON_WORDS: Final = frozenset(tuple(name.split("_")) for name in _COMMON)
_CHANGES: Final = frozenset({"PUT", "PATCH", "DELETE"})
_NUMBERS: Final = frozenset({"integer", "bigint", "decimal", "number"})

type Words = tuple[str, ...]
type Pairs = list[tuple[str, str]]
"""``(column, attribute)``."""
type RoutesOf = Callable[[str], Iterable[Route]]


@dataclass(frozen=True, slots=True)
class _Table:
    id: str
    noun: Words
    """What its rows are, in the singular (``user_groups``: user, group)."""
    columns: Mapping[Words, str]
    key: str


RESOURCE_DETECTOR: Final = "web.resource"
_ITEM: Final = re.compile(r"/\{[^{}/]+\}$")


def with_exchanged_columns(graph: LineageGraph, routes: RoutesOf) -> LineageGraph:
    """``graph`` with the columns of the flows between endpoints and the tables their handlers use."""
    graph = _with_columns(graph, routes)
    return _with_resources(graph, routes)


def _with_columns(graph: LineageGraph, routes: RoutesOf) -> LineageGraph:
    handlers: dict[tuple[str, str, str], list[int]] = defaultdict(list)  # a handler of two paths: each its own
    given: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    """The attributes that are of a row the handler is given: of no other table."""
    for index, flow in enumerate(graph.flows):
        ends = _ends(flow)
        if flow.detector == DEPENDENCY_DETECTOR:  # its columns are read from the code; where they are not, not guessed
            given[(flow.job.source_path, flow.scope, flow.target.id)].update(c.target_column for c in flow.columns)
            continue
        if not flow.columns and ends is not None and flow.scope:
            endpoint = flow.target if ends == "response" else flow.source
            handlers[(flow.job.source_path, flow.scope, endpoint.id)].append(index)
    if not handlers:
        return graph
    flows = list(graph.flows)
    for (path, scope, endpoint_id), indices in handlers.items():
        module = module_name(path)
        route = next((r for r in routes(module) if r.function == f"{module}.{scope}"), None)
        if route is None:
            continue
        answered = tuple(f for f in route.response if f.name not in given[(path, scope, endpoint_id)])
        for answers, fields in ((True, answered), (False, route.request)):
            own = {i: flows[i] for i in indices if (_ends(flows[i]) == "response") is answers}
            tables = {i: _table(f.source if answers else f.target, graph) for i, f in own.items()}
            about = next((_subject((f.target if answers else f.source).name) for f in own.values()), ())
            pairs = exchanged({i: t for i, t in tables.items() if t is not None}, fields, counts=answers, about=about)
            for index, matched in pairs.items():
                flows[index] = replace(flows[index], columns=tuple(mapping(c, a, answers) for c, a in matched))
    return replace(graph, flows=flows)


def _with_resources(graph: LineageGraph, routes: RoutesOf) -> LineageGraph:
    """``graph`` with the tables that requests on one item of a resource change, where no handler shows them."""
    served = [a for a in graph.accesses if a.attributes.get("role") == SERVER_ROLE]
    handled = {(a.job.id, a.attributes.get("scope", "")): a for a in served}
    creates: dict[str, Dataset] = {}
    returns: dict[str, Dataset] = {}
    touched: set[tuple[str, str]] = set()  # handlers that show what they change
    size: dict[str, int] = defaultdict(int)
    for flow in graph.flows:
        handler, ends = (flow.job.id, flow.scope), _ends(flow)
        if not flow.columns or ends is None or handler not in handled:
            continue
        if ends == "request":
            touched.add(handler)
        endpoint, changed = (flow.target, flow.source) if ends == "response" else (flow.source, flow.target)
        path = endpoint.name
        if len(flow.columns) > 1 and len(flow.columns) > size[f"{ends} {path}"]:
            size[f"{ends} {path}"] = len(flow.columns)
            (returns if ends == "response" else creates)[path] = changed
    touched.update(
        (a.job.id, a.attributes.get("scope", ""))
        for a in graph.accesses
        if a.attributes.get("statement", "").upper() == "DELETE"
    )
    flows, accesses = list(graph.flows), list(graph.accesses)
    for access in served:
        method, scope = access.attributes.get("http_method", ""), access.attributes.get("scope", "")
        path = access.dataset.name
        if method not in _CHANGES or (access.job.id, scope) in touched or not _ITEM.search(path):
            continue
        above = _ITEM.sub("", path)
        resource = creates.get(above) or returns.get(path) or returns.get(above)
        table = _table(resource, graph) if resource is not None else None
        if resource is None or table is None:
            continue
        if method == "DELETE":
            attributes = {"scope": scope, "statement": "DELETE"}
            accesses.append(Access(
                resource, AccessMode.WRITE, access.job, access.location, RESOURCE_DETECTOR, Confidence.MEDIUM,
                access.evidence, freeze_attributes(attributes),
            ))  # fmt: skip
            continue
        module = module_name(access.job.source_path)
        route = next((r for r in routes(module) if r.function == f"{module}.{scope}"), None)
        pairs = exchanged({0: table}, route.request, counts=False).get(0) if route is not None else None
        if pairs:
            columns = tuple(mapping(column, attribute, answers=False) for column, attribute in pairs)
            flows.append(Flow(
                access.dataset, resource, access.job, access.location, RESOURCE_DETECTOR, Confidence.MEDIUM, columns,
                scope,
            ))  # fmt: skip
    return replace(graph, flows=flows, accesses=accesses)


def _ends(flow: Flow) -> str | None:
    """Which way data goes between an endpoint and a table (``None``: the flow is of something else)."""
    kinds = flow.source.kind, flow.target.kind
    if kinds == (DatasetKind.TABLE, DatasetKind.API):
        return "response"
    return "request" if kinds == (DatasetKind.API, DatasetKind.TABLE) else None


def mapping(column: str, attribute: str, answers: bool) -> ColumnMapping:
    source, target = (column, attribute) if answers else (attribute, column)
    same = words(column) == words(attribute)
    return ColumnMapping(target, source, TransformationType.IDENTITY if same else TransformationType.TRANSFORMATION)


def _table(dataset: Dataset, graph: LineageGraph) -> _Table | None:
    schema = graph.schemas.get(dataset.id)
    if schema is None or not schema.fields:
        return None
    name = schema.dataset.name.rpartition(".")[2]
    key = next((f.name for f in schema.fields if f.primary_key), "")
    return _Table(schema.dataset.id, _singular(words(name)), {words(f.name): f.name for f in schema.fields}, key)


def _subject(path: str) -> Words:
    """What a path ends with, in the singular: ``order`` of ``/shops/{id}/orders/{order_id}``."""
    static = [s for s in path.partition("?")[0].split("/") if s and "{" not in s]
    return _singular(words(static[-1])) if static else ()


def exchanged(
    tables: Mapping[int, _Table], fields: Iterable[SchemaField], *, counts: bool, about: Words = ()
) -> dict[int, Pairs]:
    """The columns and attributes each table exchanges with ``fields`` (``counts``: also numbers and lists of rows),
    where the endpoint is ``about`` the rows of one of them."""
    free = {words(f.name): f for f in fields}
    found: dict[int, Pairs] = defaultdict(list)
    used: dict[int, set[str]] = defaultdict(set)

    def match(index: int, column: str, attribute: Words) -> None:
        if attribute in free and column not in used[index]:
            found[index].append((column, free.pop(attribute).name))
            used[index].add(column)

    def telling(index: int) -> tuple[bool, int, int, str]:
        shared = [w for w in tables[index].columns if w in free]
        named = bool(about) and len(shared) > 1 and tables[index].noun[-len(about) :] == about
        return named, sum(w not in _COMMON_WORDS for w in shared), len(shared), tables[index].id

    ranked = sorted(tables, key=telling, reverse=True)
    if ranked and telling(ranked[0])[2] > 1:
        for attribute, column in tables[ranked[0]].columns.items():
            match(ranked[0], column, attribute)
    for index in tables:
        for attribute in list(free):
            column = _owned(attribute, tables[index])
            if column:
                match(index, column, attribute)
    for attribute in list(free):
        having = [i for i in tables if attribute in tables[i].columns]
        if len(having) == 1 and attribute not in _COMMON_WORDS:
            match(having[0], tables[having[0]].columns[attribute], attribute)
    if counts:
        for attribute, field in list(free.items()):
            counted = [i for i in tables if tables[i].key and _about(attribute, field, tables[i])]
            if counted:
                best = max(counted, key=lambda i: (len(set(tables[i].noun) & set(_singular(attribute))), -i))
                match(best, tables[best].key, attribute)
    return {index: pairs for index, pairs in found.items() if pairs}


def _owned(attribute: Words, table: _Table) -> str:
    """The column of ``table`` an attribute named after it is: ``group_name`` of ``user_groups`` its ``name``."""
    for size in range(1, len(attribute)):
        owner, rest = _singular(attribute[:size]), attribute[size:]
        if rest in table.columns and owner == table.noun[-len(owner) :]:
            return table.columns[rest]
    return ""


def _about(attribute: Words, field: SchemaField, table: _Table) -> bool:
    """A number or a list named after the rows of a table."""
    counted = field.data_type in _NUMBERS and "id" not in attribute
    return (counted or field.data_type == "array") and table.noun[-1] in _singular(attribute)


def _singular(name: Words) -> Words:
    return tuple(singular(word) for word in name)
