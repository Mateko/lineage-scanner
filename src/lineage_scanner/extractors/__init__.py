"""File-type specific extractors (adapters) behind the :class:`Extractor` port."""

from lineage_scanner.extractors.base import ExtractionContext, Extractor
from lineage_scanner.extractors.registry import BUILTIN_EXTRACTORS, ExtractorRegistry, build_context

__all__ = ["BUILTIN_EXTRACTORS", "ExtractionContext", "Extractor", "ExtractorRegistry", "build_context"]
