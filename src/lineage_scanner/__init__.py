"""lineage-scanner: static data-source discovery and data lineage for polyglot codebases, by Entitix.

Its JSON report and CSV inventory import into Entitix (https://entitix.tech), self-hosted data governance with
column-level lineage and impact analysis.

Quick start::

    from lineage_scanner import scan

    result = scan("path/to/repo", sql_dialect="snowflake")
    graph = result.graph
    for dataset in graph.downstream("warehouse://raw.trades"):
        print(dataset.id)
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

__version__ = "0.4.0"
HOMEPAGE = "https://entitix.tech"
"""Entitix, who develop lineage-scanner: OpenLineage ``producer`` URIs, reports and the HTTP user agent refer to it."""

if TYPE_CHECKING:
    from lineage_scanner.config import ScanConfig
    from lineage_scanner.pipeline.scanner import Scanner, ScanResult


def scan(path: Any, config: ScanConfig | None = None, **overrides: Any) -> ScanResult:
    """Scan ``path`` and return a :class:`~lineage_scanner.pipeline.scanner.ScanResult`."""
    from lineage_scanner.pipeline.scanner import scan as _scan  # noqa: PLC0415 - keep import light

    return _scan(path, config, **overrides)


def __getattr__(name: str) -> Any:
    if name == "Scanner":
        from lineage_scanner.pipeline.scanner import Scanner  # noqa: PLC0415

        return Scanner
    if name == "ScanConfig":
        from lineage_scanner.config import ScanConfig  # noqa: PLC0415

        return ScanConfig
    raise AttributeError(name)


__all__ = ["ScanConfig", "ScanResult", "Scanner", "__version__", "scan"]
