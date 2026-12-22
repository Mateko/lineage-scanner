"""Tables an OpenLineage file describes (``ddl.ndjson`` of ddl-harvester): their columns, and where they are.

SQL in code names a table without its database, and often without its schema. Where such a file has the only table a
name can mean, the scan uses its OpenLineage identity - ``postgres://db:5432`` and ``shop.sales.orders`` -, the same
every other tool gives it. A name that could mean several tables stays as the code writes it.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any, Final

from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaOrigin
from lineage_scanner.domain.graph import LineageGraph, LineageGraphBuilder
from lineage_scanner.domain.models import Dataset, DatasetKind, ExtractionResult, SchemaField
from lineage_scanner.domain.table_names import resolve_name
from lineage_scanner.schemas.formats import SchemaFormatError

SUFFIXES: Final = frozenset({".ndjson", ".jsonl"})


def openlineage_relations(text: str, source: str) -> list[RelationSchema]:
    """The tables with columns, as the ``schema`` and ``ddl_constraints`` facets describe them."""
    relations = []
    for dataset in _datasets(text, source):
        facets = _dict(dataset.get("facets"))
        rules = _dict(facets.get("ddl_constraints"))
        keys = rules.get("primaryKey") or ()
        nullable = {f.get("name"): f.get("nullable") for f in _dicts(rules.get("fields"))}
        referred = {}
        for key in _dicts(rules.get("foreignKeys")):
            target = _dict(key.get("references"))
            for column, other in zip(key.get("fields") or (), target.get("fields") or (), strict=False):
                referred[column] = f"{target.get('name', '')}.{other}"
        fields = tuple(
            SchemaField(
                str(f["name"]), str(f.get("type") or ""), nullable.get(f["name"]), f["name"] in keys,
                str(f.get("description") or ""), referred.get(f["name"], ""),
            )
            for f in _dicts(_dict(facets.get("schema")).get("fields"))
            if f.get("name")
        )  # fmt: skip
        if fields:
            names = tuple(f.name for f in fields)
            relations.append(RelationSchema(str(dataset["name"]), names, SchemaOrigin.DECLARED, source, fields))
    if not relations:
        raise SchemaFormatError(f"no table schemas found in {Path(source).name}")
    return relations


def located(graph: LineageGraph, files: Iterable[Path], unknown: str) -> LineageGraph:
    """``graph`` with the tables of no known system (namespace ``unknown``) named as ``files`` do."""
    places: dict[str, set[str]] = defaultdict(set)
    for path in files:
        if path.suffix.lower() in SUFFIXES:
            for dataset in _datasets(path.read_text(encoding="utf-8", errors="replace"), str(path)):
                if dataset.get("namespace"):
                    places[str(dataset["name"])].add(str(dataset["namespace"]))
    named: dict[str, Dataset] = {}
    for key, table in graph.datasets.items():
        if places and table.kind is DatasetKind.TABLE and table.namespace == unknown:
            name = resolve_name(table.name, places)
            if name is not None and len(places[name]) == 1:
                named[key] = Dataset(next(iter(places[name])), name, DatasetKind.TABLE)
    return _renamed(graph, named) if named else graph


def _renamed(graph: LineageGraph, named: Mapping[str, Dataset]) -> LineageGraph:
    def of(dataset: Dataset) -> Dataset:
        return named.get(dataset.id, dataset)

    result = ExtractionResult(
        path="", language="",
        jobs=list(graph.jobs.values()),
        accesses=[replace(a, dataset=of(a.dataset)) for a in graph.accesses],
        flows=[replace(f, source=of(f.source), target=of(f.target)) for f in graph.flows],
        schemas=[replace(s, dataset=of(s.dataset)) for s in graph.schemas.values()],
    )  # fmt: skip
    rebuilt = LineageGraphBuilder(infer_cooccurrence=False).add_derived(result).build()
    return replace(
        rebuilt, diagnostics=graph.diagnostics, files_scanned=graph.files_scanned, uses=graph.uses, calls=graph.calls
    )


def _datasets(text: str, source: str) -> Iterator[Mapping[str, Any]]:
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:
            raise SchemaFormatError(f"cannot parse line {number} of {Path(source).name}: {error}") from error
        found = _dict(event)
        for item in (found.get("dataset"), *_dicts(found.get("inputs")), *_dicts(found.get("outputs"))):
            if _dict(item).get("name"):
                yield _dict(item)


def _dict(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _dicts(value: object) -> list[Mapping[str, Any]]:
    return [item for item in value if isinstance(item, Mapping)] if isinstance(value, list) else []
