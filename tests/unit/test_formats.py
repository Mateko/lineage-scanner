"""Text exporters."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import networkx as nx

from lineage_scanner.exporters.formats import _lineage_datasets


def test_a_limited_chart_shows_the_same_datasets_in_every_run() -> None:
    names = [f"d{i:02}" for i in range(40)]
    datasets = {name: SimpleNamespace(id=name) for name in names}
    flows = [
        SimpleNamespace(source=datasets[a], target=datasets[b])
        for a, b in zip(names, names[1:] + names[:1], strict=True)
    ]
    graph: Any = SimpleNamespace(
        flows=flows, datasets=datasets, flow_graph=nx.DiGraph((f.source.id, f.target.id) for f in flows)
    )
    assert [d.id for d in _lineage_datasets(graph, 5)] == names[:5]
