"""Exporter port, export context and shared helpers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime

from lineage_scanner import __version__
from lineage_scanner.areas import AreaPlan
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import AccessMode, Dataset, DatasetKind

#: Colour-blind friendly categorical palette (Tableau 10) keyed by dataset kind.
KIND_COLORS: dict[DatasetKind, str] = {
    DatasetKind.TABLE: "#4C78A8",
    DatasetKind.DATABASE: "#2E5E8C",
    DatasetKind.FILE: "#59A14F",
    DatasetKind.OBJECT_STORE: "#76B7B2",
    DatasetKind.API: "#F28E2B",
    DatasetKind.STREAM: "#B07AA1",
    DatasetKind.QUEUE: "#9C755F",
    DatasetKind.MARKET_DATA: "#E15759",
    DatasetKind.UNKNOWN: "#9D9D9D",
}


@dataclass(frozen=True, slots=True)
class ExportContext:
    root: str = ""
    project: str = ""
    generated_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat(timespec="seconds"))
    version: str = __version__
    max_nodes: int = 400
    areas: AreaPlan = field(default_factory=AreaPlan)
    """What people decided on the areas of the code base."""


class Exporter(ABC):
    """Strategy: renders a :class:`LineageGraph` into one output format."""

    name: str = ""
    extension: str = ""
    description: str = ""
    imports_into_entitix: bool = False
    """Entitix (:data:`~lineage_scanner.HOMEPAGE`) imports the format: listed by ``formats``, suggested after a scan."""

    @abstractmethod
    def render(self, graph: LineageGraph, context: ExportContext) -> str: ...


@dataclass(frozen=True, slots=True)
class InventoryRow:
    """Per-dataset summary shared by the tabular, markdown and HTML exporters."""

    dataset: Dataset
    modes: tuple[str, ...]
    files: tuple[str, ...]
    first_location: str
    max_confidence: float
    detectors: tuple[str, ...]
    upstream: int
    downstream: int
    vendor: str = ""


def inventory(graph: LineageGraph) -> list[InventoryRow]:
    modes: dict[str, set[str]] = defaultdict(set)
    files: dict[str, set[str]] = defaultdict(set)
    detectors: dict[str, set[str]] = defaultdict(set)
    first: dict[str, str] = {}
    confidence: dict[str, float] = defaultdict(float)
    vendors: dict[str, str] = {}
    for access in graph.accesses:
        key = access.dataset.id
        modes[key].add(access.mode.value)
        files[key].add(access.location.path)
        detectors[key].add(access.detector)
        first.setdefault(key, str(access.location))
        confidence[key] = max(confidence[key], access.confidence)
        if access.attributes.get("vendor"):
            vendors[key] = access.attributes["vendor"]
    for flow in graph.flows:
        for dataset in (flow.source, flow.target):
            first.setdefault(dataset.id, str(flow.location))
            files[dataset.id].add(flow.location.path)
            confidence[dataset.id] = max(confidence[dataset.id], flow.confidence)
    flow_graph = graph.flow_graph
    rows = [
        InventoryRow(
            dataset=dataset,
            modes=tuple(sorted(modes[key], key=_mode_order)),
            files=tuple(sorted(files[key])),
            first_location=first.get(key, ""),
            max_confidence=round(confidence[key], 2),
            detectors=tuple(sorted(detectors[key])),
            upstream=flow_graph.in_degree(key) if key in flow_graph else 0,
            downstream=flow_graph.out_degree(key) if key in flow_graph else 0,
            vendor=vendors.get(key, ""),
        )
        for key, dataset in graph.datasets.items()
    ]
    return sorted(rows, key=lambda r: (r.dataset.kind.value, r.dataset.id))


def _mode_order(mode: str) -> int:
    order = [m.value for m in AccessMode]
    return order.index(mode) if mode in order else len(order)
