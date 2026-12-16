"""Port of schema discovery: a provider learns relation schemas from one kind of file."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar

from lineage_scanner.analysis.sql.analyzer import RelationDefinition, SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import RelationSchema
from lineage_scanner.discovery.files import SourceFile


@dataclass(slots=True)
class SchemaFacts:
    relations: list[RelationSchema] = field(default_factory=list)
    definitions: list[RelationDefinition] = field(default_factory=list)


class SchemaProvider(ABC):
    """Port: learns relation schemas from one kind of file."""

    name: str = "schema"
    hint: ClassVar[re.Pattern[str] | None] = None
    """What a supported file holds for the provider to read it (``None``: any supported file is read).

    For providers of files of a language (Python models): the other files of that language are no input of
    the schemas, so editing them keeps the schemas of an incremental scan.
    """

    @abstractmethod
    def supports(self, file: SourceFile) -> bool: ...

    def prepare(self, files: Sequence[SourceFile]) -> None:  # noqa: B027 - optional hook, no-op by default
        """Called before :meth:`inputs` and :meth:`collect` with every scanned file the provider supports.

        For providers whose files depend on each other (Terraform modules calling modules).
        """

    @abstractmethod
    def collect(self, file: SourceFile, content: str) -> SchemaFacts: ...

    def inputs(self, file: SourceFile) -> Iterator[Path]:
        """Files outside the scan that :meth:`collect` reads for ``file`` (they are part of cache keys)."""
        return iter(())


SchemaProviderFactory = Callable[[SqlAnalyzer], SchemaProvider]
