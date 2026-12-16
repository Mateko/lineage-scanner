"""Output formats (Strategy pattern) and their registry."""

from __future__ import annotations

import logging
from importlib.metadata import entry_points

from lineage_scanner.exporters.base import ExportContext, Exporter, InventoryRow, inventory
from lineage_scanner.exporters.entitix import EntitixExporter
from lineage_scanner.exporters.formats import CsvExporter, DotExporter, JsonExporter, MarkdownExporter, MermaidExporter
from lineage_scanner.exporters.html import HtmlExporter
from lineage_scanner.exporters.openlineage import OpenLineageExporter, emit_events

PLUGIN_GROUP = "lineage_scanner.exporters"
_log = logging.getLogger(__name__)


def available_exporters() -> dict[str, type[Exporter]]:
    exporters: dict[str, type[Exporter]] = {
        cls.name: cls
        for cls in (
            JsonExporter,
            OpenLineageExporter,
            HtmlExporter,
            MermaidExporter,
            DotExporter,
            CsvExporter,
            MarkdownExporter,
            EntitixExporter,
        )
    }
    for entry in entry_points(group=PLUGIN_GROUP):
        try:
            exporter = entry.load()
        except Exception:  # noqa: BLE001 - a broken plugin must not break exporting
            _log.warning("Failed to load exporter plugin %s", entry.name, exc_info=True)
            continue
        if isinstance(exporter, type) and issubclass(exporter, Exporter):
            exporters[exporter.name or entry.name] = exporter
    return exporters


def get_exporter(name: str) -> Exporter:
    exporters = available_exporters()
    try:
        return exporters[name]()
    except KeyError:
        raise ValueError(f"Unknown format {name!r}; choose from {', '.join(sorted(exporters))}") from None


__all__ = [
    "CsvExporter",
    "DotExporter",
    "EntitixExporter",
    "ExportContext",
    "Exporter",
    "HtmlExporter",
    "InventoryRow",
    "JsonExporter",
    "MarkdownExporter",
    "MermaidExporter",
    "OpenLineageExporter",
    "available_exporters",
    "emit_events",
    "get_exporter",
    "inventory",
]
