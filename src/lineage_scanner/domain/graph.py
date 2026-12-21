"""The lineage graph aggregate and its builder."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, replace
from functools import cached_property
from typing import Final

import networkx as nx

from lineage_scanner.domain.linkage import carries
from lineage_scanner.domain.models import (
    UNIT_ATTRIBUTE,
    Access,
    Confidence,
    Dataset,
    DatasetKind,
    DatasetSchema,
    Diagnostic,
    ExtractionResult,
    Flow,
    Job,
)

INFERRED_DETECTOR: Final = "inferred:co-occurrence"
_MAX_INFERRED_PAIRS_PER_JOB: Final = 30
_MAX_ACCESSES_FOR_INFERENCE: Final = 16


@dataclass(frozen=True, slots=True)
class GraphStats:
    files: int
    jobs: int
    datasets: int
    accesses: int
    flows: int
    column_mappings: int
    diagnostics: int
    datasets_by_kind: dict[str, int]


@dataclass
class LineageGraph:
    """Datasets, jobs and the edges between them, with traversal helpers."""

    datasets: dict[str, Dataset] = field(default_factory=dict)
    jobs: dict[str, Job] = field(default_factory=dict)
    accesses: list[Access] = field(default_factory=list)
    flows: list[Flow] = field(default_factory=list)
    diagnostics: list[Diagnostic] = field(default_factory=list)
    files_scanned: int = 0
    schemas: dict[str, DatasetSchema] = field(default_factory=dict)
    """The fields of datasets, by dataset id, where a schema declares them."""
    uses: dict[str, tuple[str, ...]] = field(default_factory=dict)
    """The names of other Python modules of the project a job calls - functions, classes, methods they inherit -,
    qualified and through the packages that re-export them, by the job's id. Not part of ``lineage.json``."""
    calls: dict[str, tuple[str, ...]] = field(default_factory=dict)
    """Of those, the functions and methods whose summaries the linker carries into the job (no class it creates, no
    method a class inherits from a library: a framework may run them)."""

    # -------------------------------------------------------------- queries
    @cached_property
    def flow_graph(self) -> nx.DiGraph[str]:
        graph: nx.DiGraph[str] = nx.DiGraph()
        graph.add_nodes_from(self.datasets)
        for flow in self.flows:
            if graph.has_edge(flow.source.id, flow.target.id):
                graph.edges[flow.source.id, flow.target.id]["flows"].append(flow)
            else:
                graph.add_edge(flow.source.id, flow.target.id, flows=[flow])
        return graph

    def dataset(self, dataset_id: str) -> Dataset:
        try:
            return self.datasets[dataset_id]
        except KeyError:
            raise KeyError(f"Unknown dataset: {dataset_id}") from None

    def upstream(self, dataset_id: str, depth: int | None = None) -> list[Dataset]:
        self.dataset(dataset_id)
        return self._traverse(dataset_id, depth, reverse=True)

    def downstream(self, dataset_id: str, depth: int | None = None) -> list[Dataset]:
        self.dataset(dataset_id)
        return self._traverse(dataset_id, depth, reverse=False)

    def _traverse(self, dataset_id: str, depth: int | None, *, reverse: bool) -> list[Dataset]:
        graph = self.flow_graph.reverse(copy=False) if reverse else self.flow_graph
        lengths = nx.single_source_shortest_path_length(graph, dataset_id, cutoff=depth)
        ordered = sorted((dist, node) for node, dist in lengths.items() if node != dataset_id)
        return [self.datasets[node] for _, node in ordered]

    def sources(self) -> list[Dataset]:
        """Datasets that feed others but are not derived from anything."""
        graph = self.flow_graph
        return sorted(self.datasets[n] for n in graph if graph.in_degree(n) == 0 and graph.out_degree(n) > 0)

    def sinks(self) -> list[Dataset]:
        graph = self.flow_graph
        return sorted(self.datasets[n] for n in graph if graph.out_degree(n) == 0 and graph.in_degree(n) > 0)

    def accesses_for(self, dataset_id: str) -> list[Access]:
        return [a for a in self.accesses if a.dataset.id == dataset_id]

    def flows_between(self, source_id: str, target_id: str) -> list[Flow]:
        if not self.flow_graph.has_edge(source_id, target_id):
            return []
        flows: list[Flow] = self.flow_graph.edges[source_id, target_id]["flows"]
        return flows

    def filtered(self, min_confidence: float) -> LineageGraph:
        """A copy keeping only accesses/flows at or above ``min_confidence``."""
        return self.restricted(
            (a for a in self.accesses if a.confidence >= min_confidence),
            (f for f in self.flows if f.confidence >= min_confidence),
        )

    def restricted(self, accesses: Iterable[Access], flows: Iterable[Flow]) -> LineageGraph:
        """A copy with only ``accesses`` and ``flows`` (some of this graph's), and the datasets they name."""
        accesses = list(accesses)
        flows = list(flows)
        used = {a.dataset.id for a in accesses} | {d.id for f in flows for d in (f.source, f.target)}
        return LineageGraph(
            datasets={k: v for k, v in self.datasets.items() if k in used},
            jobs=dict(self.jobs),
            accesses=accesses,
            flows=flows,
            diagnostics=list(self.diagnostics),
            files_scanned=self.files_scanned,
            schemas={k: v for k, v in self.schemas.items() if k in used},
            uses=dict(self.uses),
            calls=dict(self.calls),
        )

    def with_schemas(self, schemas: Iterable[DatasetSchema]) -> LineageGraph:
        """A copy that also knows ``schemas`` (of its datasets; the fields it knows already come first)."""
        known = dict(self.schemas)
        for schema in schemas:
            dataset = self.datasets.get(schema.dataset.id)
            if dataset is not None:
                current = known.get(dataset.id)
                known[dataset.id] = current.merged(schema) if current else replace(schema, dataset=dataset)
        return replace(self, schemas=dict(sorted(known.items())))

    def stats(self) -> GraphStats:
        by_kind: dict[str, int] = defaultdict(int)
        for dataset in self.datasets.values():
            by_kind[dataset.kind.value] += 1
        return GraphStats(
            files=self.files_scanned,
            jobs=len(self.jobs),
            datasets=len(self.datasets),
            accesses=len(self.accesses),
            flows=len(self.flows),
            column_mappings=sum(len(f.columns) for f in self.flows),
            diagnostics=len(self.diagnostics),
            datasets_by_kind=dict(sorted(by_kind.items())),
        )


class LineageGraphBuilder:
    """Builds a :class:`LineageGraph` from per-file extraction results.

    Responsibilities:
    * de-duplicate datasets / accesses / flows,
    * merge duplicated flows (max confidence, union of column mappings),
    * optionally infer low-confidence flows for writes whose inputs are
      unknown, based on reads in the same job (co-occurrence).
    """

    def __init__(self, *, infer_cooccurrence: bool = True) -> None:
        self._infer = infer_cooccurrence
        self._datasets: dict[str, Dataset] = {}
        self._jobs: dict[str, Job] = {}
        self._accesses: dict[Access, None] = {}
        self._flows: dict[tuple[str, str, str], Flow] = {}
        self._diagnostics: list[Diagnostic] = []
        self._schemas: list[DatasetSchema] = []
        self._files = 0
        self._summarised: set[str] = set()  # the functions whose summaries the modules export
        self._exports: dict[str, dict[str, str]] = {}  # by module: the names it imports -> what they are
        self._called: dict[str, set[str]] = defaultdict(set)  # by job: the project names it calls

    def add(self, result: ExtractionResult) -> LineageGraphBuilder:
        self._files += 1
        return self.add_derived(result)

    def add_derived(self, result: ExtractionResult) -> LineageGraphBuilder:
        """Findings that span files (cross-module linking): merged like a file's, but not counted as one."""
        for job in result.jobs:
            self._jobs.setdefault(job.id, job)
        for access in result.accesses:
            self._register(access.dataset)
            self._jobs.setdefault(access.job.id, access.job)
            self._accesses.setdefault(access, None)
        for flow in result.flows:
            self._add_flow(flow)
        for schema in result.schemas:
            self._register(schema.dataset)
            self._schemas.append(schema)
        self._diagnostics.extend(result.diagnostics)
        if result.linkage is not None:
            self._summarised.update(function.name for function in result.linkage.functions)
            self._exports[result.linkage.module] = dict(result.linkage.exports)
            for call in result.linkage.calls:
                self._called[call.job.id].add(call.target)
        return self

    def add_all(self, results: Iterable[ExtractionResult]) -> LineageGraphBuilder:
        for result in results:
            self.add(result)
        return self

    def add_diagnostics(self, diagnostics: Iterable[Diagnostic]) -> LineageGraphBuilder:
        """Diagnostics that do not belong to an extracted file (schema collection, configuration ...)."""
        self._diagnostics.extend(diagnostics)
        return self

    def build(self) -> LineageGraph:
        if self._infer:
            for flow in self._cooccurrence_flows():
                self._add_flow(flow)
        canonical = self._datasets
        accesses = [replace(a, dataset=canonical[a.dataset.id]) for a in self._accesses]
        flows = [replace(f, source=canonical[f.source.id], target=canonical[f.target.id]) for f in self._flows.values()]
        uses, calls = self._calls()
        return LineageGraph(
            datasets=dict(sorted(canonical.items())),
            jobs=dict(sorted(self._jobs.items())),
            accesses=sorted(accesses, key=_access_sort_key),
            flows=sorted(flows, key=lambda f: (f.source.id, f.target.id, f.job.id)),
            diagnostics=self._diagnostics,
            files_scanned=self._files,
            uses=uses,
            calls=calls,
        ).with_schemas(sorted(self._schemas, key=lambda s: (s.dataset.id, s.source)))

    def _calls(self) -> tuple[dict[str, tuple[str, ...]], dict[str, tuple[str, ...]]]:
        """``uses`` and ``calls`` of the graph."""
        uses: dict[str, tuple[str, ...]] = {}
        calls: dict[str, tuple[str, ...]] = {}
        for job, names in sorted(self._called.items()):
            uses[job] = tuple(sorted({self._resolved(name) for name in names}))
            if summarised := tuple(name for name in uses[job] if name in self._summarised):
                calls[job] = summarised
        return uses, calls

    def _resolved(self, name: str, hops: int = 0) -> str:
        """What ``name`` is, through the imports of the packages it is re-exported by (as the linker follows them)."""
        if name in self._summarised or hops > _MAX_EXPORT_HOPS:
            return name
        parts = name.split(".")
        for cut in range(len(parts) - 1, 0, -1):
            alias = self._exports.get(".".join(parts[:cut]), {}).get(parts[cut])
            if alias is not None:
                return self._resolved(".".join([alias, *parts[cut + 1 :]]), hops + 1)
        return name

    # ------------------------------------------------------------ internals
    def _register(self, dataset: Dataset) -> None:
        current = self._datasets.get(dataset.id)
        if current is None or (current.kind is DatasetKind.UNKNOWN and dataset.kind is not DatasetKind.UNKNOWN):
            self._datasets[dataset.id] = dataset

    def _add_flow(self, flow: Flow) -> None:
        if flow.source.id == flow.target.id and not flow.columns:
            return
        self._register(flow.source)
        self._register(flow.target)
        self._jobs.setdefault(flow.job.id, flow.job)
        existing = self._flows.get(flow.key)
        if existing is None:
            self._flows[flow.key] = flow
            return
        best = flow if flow.confidence > existing.confidence else existing
        columns = tuple(dict.fromkeys((*existing.columns, *flow.columns)))
        self._flows[flow.key] = replace(best, columns=columns)

    def _cooccurrence_flows(self) -> Iterator[Flow]:
        reads: dict[tuple[str, str | None], list[Access]] = defaultdict(list)
        writes: dict[tuple[str, str | None], list[Access]] = defaultdict(list)
        for access in self._accesses:
            if access.dataset.is_dynamic:
                continue
            group = (access.job.id, access.attributes.get(UNIT_ATTRIBUTE))
            if access.mode.reads:
                reads[group].append(access)
            if access.mode.writes:
                writes[group].append(access)
        explained = {(f.target.id, f.job.id) for f in self._flows.values()}
        for (job_id, unit), job_writes in writes.items():
            sources = _unique_datasets(reads.get((job_id, unit), []))
            targets = [w for w in job_writes if (w.dataset.id, job_id) not in explained]
            # Large modules touching many datasets are rarely a single pipeline: guessing would be noise.
            if len(sources) + len(_unique_datasets(job_writes)) > _MAX_ACCESSES_FOR_INFERENCE:
                continue
            if not sources or len(sources) * len(targets) > _MAX_INFERRED_PAIRS_PER_JOB:
                continue
            for write in targets:
                for source in sources:
                    if source.id != write.dataset.id and carries(source, write):
                        yield Flow(
                            source=source,
                            target=write.dataset,
                            job=write.job,
                            location=write.location,
                            detector=INFERRED_DETECTOR,
                            confidence=min(Confidence.LOW, write.confidence),
                        )


def _unique_datasets(accesses: Iterable[Access]) -> list[Dataset]:
    return list(dict.fromkeys(a.dataset for a in accesses))


def _access_sort_key(access: Access) -> tuple[str, int, str, str]:
    return (access.location.path, access.location.line, access.dataset.id, access.mode.value)


_MAX_EXPORT_HOPS: Final = 8  # as the linker follows them
