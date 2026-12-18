"""Groups of a weighted graph whose nodes are linked more with each other than with the rest.

The Louvain method (Blondel et al., 2008): nodes move to the neighbouring group that raises modularity most, then
the groups become the nodes of a smaller graph, until nothing moves. Nodes are visited in their order and ties go to
the group with the smaller name, so one graph always has one answer.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Mapping

type Links = Mapping[tuple[str, str], int]
"""Weights of undirected links; both directions of one add up."""


def communities(nodes: Collection[str], links: Links, resolution: float = 1.0) -> dict[str, str]:
    """The group of every node, named by one of its nodes. A higher ``resolution`` makes more, smaller groups."""
    group = {node: node for node in nodes}
    while True:
        condensed: dict[tuple[str, str], int] = defaultdict(int)
        for (a, b), weight in links.items():
            condensed[min(group[a], group[b]), max(group[a], group[b])] += weight
        merged = _moved(sorted(set(group.values())), condensed, resolution)
        if all(name == target for name, target in merged.items()):
            return group
        group = {node: merged[name] for node, name in group.items()}


def _moved(nodes: list[str], links: Links, resolution: float) -> dict[str, str]:
    """One level of the method: single nodes moved between groups until none gains by moving."""
    neighbours: dict[str, dict[str, int]] = {node: defaultdict(int) for node in nodes}
    degree = dict.fromkeys(nodes, 0)
    for (a, b), weight in links.items():
        degree[a] += weight
        degree[b] += weight
        if a != b:
            neighbours[a][b] += weight
            neighbours[b][a] += weight
    doubled = sum(degree.values())
    group = {node: node for node in nodes}
    total = dict(degree)
    moving = doubled > 0
    while moving:
        moving = False
        for node in nodes:
            own = group[node]
            total[own] -= degree[node]
            linked: dict[str, int] = defaultdict(int, {own: 0})
            for other, weight in neighbours[node].items():
                linked[group[other]] += weight
            gains = {g: w - resolution * total[g] * degree[node] / doubled for g, w in linked.items()}
            best = min(gains, key=lambda g: (-gains[g], g))
            if gains[best] <= gains[own] + 1e-9:
                best = own
            total[best] += degree[node]
            group[node] = best
            moving = moving or best != own
    return group
