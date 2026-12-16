"""Text exporters: JSON, CSV inventory, Markdown, Mermaid and Graphviz DOT."""

from __future__ import annotations

import csv
import io
import json
import re
from typing import Final

from lineage_scanner import HOMEPAGE
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import Confidence, Dataset, DatasetKind
from lineage_scanner.exporters.base import KIND_COLORS, ExportContext, Exporter, inventory
from lineage_scanner.serialization import graph_to_dict


class JsonExporter(Exporter):
    name = "json"
    extension = "json"
    description = "Full lineage graph (datasets, jobs, accesses, flows, column lineage)"
    imports_into_entitix = True

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        metadata = {"root": context.root, "project": context.project, "generated_at": context.generated_at}
        return json.dumps(graph_to_dict(graph, metadata=metadata), indent=2, ensure_ascii=False) + "\n"


class CsvExporter(Exporter):
    name = "csv"
    extension = "csv"
    description = "Data source inventory, one row per dataset"
    imports_into_entitix = True

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        buffer = io.StringIO()
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(
            [
                "id",
                "kind",
                "namespace",
                "name",
                "modes",
                "vendor",
                "files",
                "first_location",
                "max_confidence",
                "upstream",
                "downstream",
                "detectors",
            ]
        )
        for row in inventory(graph):
            writer.writerow([
                row.dataset.id, row.dataset.kind.value, row.dataset.namespace, row.dataset.name,
                "|".join(row.modes), row.vendor, "|".join(row.files), row.first_location, row.max_confidence,
                row.upstream, row.downstream, "|".join(row.detectors),
            ])  # fmt: skip
        return buffer.getvalue()


class MarkdownExporter(Exporter):
    name = "markdown"
    extension = "md"
    description = "Human readable summary (great for pull-request comments)"

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        stats = graph.stats()
        lines = [
            f"# Data lineage report - {context.project or context.root}",
            "",
            f"Generated {context.generated_at} by lineage-scanner {context.version} from [Entitix]({HOMEPAGE}).",
            "",
            "| Files | Jobs | Datasets | Accesses | Flows | Column mappings |",
            "|---:|---:|---:|---:|---:|---:|",
            (
                f"| {stats.files} | {stats.jobs} | {stats.datasets} | {stats.accesses} | {stats.flows} "
                f"| {stats.column_mappings} |"
            ),
            "",
            "## Data sources by kind",
            "",
            *(f"- **{kind}**: {count}" for kind, count in stats.datasets_by_kind.items()),
            "",
            "## Inventory",
            "",
            "| Dataset | Kind | Modes | Where | Confidence |",
            "|---|---|---|---|---:|",
        ]
        lines.extend(
            f"| `{_md(row.dataset.id)}` | {row.dataset.kind.value} | {', '.join(row.modes)} "
            f"| {_md(row.first_location)} | {row.max_confidence:.2f} |"
            for row in inventory(graph)
        )
        lines += [
            "",
            "## Lineage flows",
            "",
            "| Source | Target | Via | Columns | Confidence |",
            "|---|---|---|---:|---:|",
        ]
        for flow in graph.flows:
            lines.append(
                f"| `{_md(flow.source.id)}` | `{_md(flow.target.id)}` | {_md(str(flow.location))} "
                f"| {len(flow.columns)} | {flow.confidence:.2f} |"
            )
        return "\n".join(lines) + "\n"


_MERMAID_SHAPES: Final[dict[DatasetKind, tuple[str, str]]] = {
    DatasetKind.TABLE: ("[(", ")]"),
    DatasetKind.DATABASE: ("[(", ")]"),
    DatasetKind.FILE: ("[/", "/]"),
    DatasetKind.OBJECT_STORE: ("[\\", "/]"),
    DatasetKind.API: ("{{", "}}"),
    DatasetKind.STREAM: (">", "]"),
    DatasetKind.QUEUE: (">", "]"),
    DatasetKind.MARKET_DATA: ("([", "])"),
    DatasetKind.UNKNOWN: ("[", "]"),
}


def _lineage_datasets(graph: LineageGraph, limit: int) -> list[Dataset]:
    ids = {d.id for f in graph.flows for d in (f.source, f.target)}
    ranked = sorted(ids, key=lambda i: -graph.flow_graph.degree(i))
    return [graph.datasets[i] for i in sorted(ranked[:limit])]


class MermaidExporter(Exporter):
    name = "mermaid"
    extension = "mmd"
    description = "Mermaid flowchart (renders in GitHub / GitLab markdown)"

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        datasets = _lineage_datasets(graph, context.max_nodes)
        ids = {d.id: f"d{i}" for i, d in enumerate(datasets)}
        lines = ["flowchart LR"]
        for kind, color in KIND_COLORS.items():
            lines.append(f"  classDef {kind.value} fill:{color},stroke:#333,color:#fff")
        for dataset in datasets:
            left, right = _MERMAID_SHAPES[dataset.kind]
            lines.append(f'  {ids[dataset.id]}{left}"{_mermaid(dataset.id)}"{right}:::{dataset.kind.value}')
        for flow in graph.flows:
            if flow.source.id not in ids or flow.target.id not in ids:
                continue
            arrow = "-.->" if flow.confidence < Confidence.MEDIUM else "-->"
            label = _mermaid(flow.job.name.rsplit("/", 1)[-1])
            lines.append(f'  {ids[flow.source.id]} {arrow}|"{label}"| {ids[flow.target.id]}')
        return "\n".join(lines) + "\n"


_DOT_SHAPES: Final[dict[DatasetKind, str]] = {
    DatasetKind.TABLE: "cylinder",
    DatasetKind.DATABASE: "cylinder",
    DatasetKind.FILE: "note",
    DatasetKind.OBJECT_STORE: "folder",
    DatasetKind.API: "hexagon",
    DatasetKind.STREAM: "cds",
    DatasetKind.QUEUE: "cds",
    DatasetKind.MARKET_DATA: "doubleoctagon",
    DatasetKind.UNKNOWN: "box",
}


class DotExporter(Exporter):
    name = "dot"
    extension = "dot"
    description = "Graphviz DOT (render with `dot -Tsvg lineage.dot -o lineage.svg`)"

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        datasets = _lineage_datasets(graph, context.max_nodes)
        ids = {d.id for d in datasets}
        lines = [
            "digraph lineage {",
            '  rankdir=LR; bgcolor="transparent";',
            '  node [style=filled, fontname="Helvetica", fontsize=10, fontcolor="white"];',
            '  edge [fontname="Helvetica", fontsize=8, color="#666666"];',
        ]
        lines.extend(
            f'  "{_dot(dataset.id)}" [shape={_DOT_SHAPES[dataset.kind]}, fillcolor="{KIND_COLORS[dataset.kind]}", '
            f'tooltip="{dataset.kind.value}"];'
            for dataset in datasets
        )
        for flow in graph.flows:
            if flow.source.id in ids and flow.target.id in ids:
                style = "dashed" if flow.confidence < Confidence.MEDIUM else "solid"
                lines.append(
                    f'  "{_dot(flow.source.id)}" -> "{_dot(flow.target.id)}" '
                    f'[label="{_dot(flow.job.name.rsplit("/", 1)[-1])}", style={style}];'
                )
        lines.append("}")
        return "\n".join(lines) + "\n"


def _mermaid(text: str) -> str:
    return re.sub(r'["`]', "'", text).replace("{", "#123;").replace("}", "#125;")[:120]


def _dot(text: str) -> str:
    return text.replace("\\", "\\\\").replace('"', '\\"')


def _md(text: str) -> str:
    return text.replace("|", "\\|").replace("`", "'")
