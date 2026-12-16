"""Incremental scans: a content-addressed cache of per-file results with verifying dependency traces."""

from lineage_scanner.cache.incremental import CacheStats, ScanCache
from lineage_scanner.cache.trace import (
    Recorder,
    Trace,
    TracedCatalog,
    TracedFiles,
    TracedModules,
    TracedTerraform,
    traced,
    verify,
)

__all__ = [
    "CacheStats", "Recorder", "ScanCache", "Trace", "TracedCatalog", "TracedFiles", "TracedModules", "TracedTerraform",
    "traced", "verify",
]  # fmt: skip
