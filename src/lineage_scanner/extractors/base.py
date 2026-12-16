"""Extractor port and shared services (dependency-injection context)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass

from lineage_scanner.analysis.code.analyzer import CodeAnalyzer
from lineage_scanner.analysis.code.literals import LiteralClassifier
from lineage_scanner.analysis.code.rules.engine import RuleEngine
from lineage_scanner.analysis.iac.terraform import TerraformSymbols
from lineage_scanner.analysis.sql.mapper import SqlLineageMapper
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    Confidence,
    Dataset,
    ExtractionResult,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.domain.redaction import evidence
from lineage_scanner.facts import RepositoryFiles


@dataclass(frozen=True, slots=True)
class ExtractionContext:
    """Services shared by all extractors of one scan."""

    config: ScanConfig
    project: str
    resolver: DatasetResolver
    sql: SqlLineageMapper
    rules: RuleEngine
    classifier: LiteralClassifier
    code: CodeAnalyzer
    terraform: TerraformSymbols | None = None
    """Evaluated Terraform modules of the repository (``None``: each ``.tf`` file is evaluated on its own)."""
    files: RepositoryFiles | None = None
    """The repository's files (``None``: documents that name other files are analysed without them)."""


class Extractor(ABC):
    """Port: extracts accesses and flows from one kind of file.

    The registry picks the supporting extractor with the highest ``priority``
    (chain of responsibility), so specialised extractors (OpenAPI, dbt ...)
    pre-empt generic ones (YAML config, SQL).
    """

    name: str = "extractor"
    priority: int = 0

    def __init__(self, context: ExtractionContext) -> None:
        self.context = context

    @abstractmethod
    def supports(self, file: SourceFile, head: str) -> bool:
        """``head`` holds the first few KB of the file for content sniffing."""

    @abstractmethod
    def extract(self, file: SourceFile, content: str) -> ExtractionResult: ...

    # ------------------------------------------------------------ helpers
    def job(self, file: SourceFile) -> Job:
        return Job(namespace=self.context.project, name=file.relative_path, language=file.language.value)

    def new_result(self, file: SourceFile) -> ExtractionResult:
        return ExtractionResult(path=file.relative_path, language=file.language.value, jobs=[self.job(file)])

    def access(
        self,
        file: SourceFile,
        dataset: Dataset,
        mode: AccessMode,
        line: int,
        *,
        detector: str,
        confidence: float = Confidence.HIGH,
        snippet: str = "",
        attributes: Mapping[str, str | None] | None = None,
    ) -> Access:
        return Access(
            dataset=dataset,
            mode=mode,
            job=self.job(file),
            location=SourceLocation(file.relative_path, line),
            detector=detector,
            confidence=confidence,
            evidence=evidence(snippet),
            attributes=freeze_attributes(attributes),
        )


def line_of(content: str, needle: str, start: int = 0) -> int:
    """1-based line of the first occurrence of ``needle`` (1 when absent)."""
    index = content.find(needle, start) if needle else -1
    return content.count("\n", 0, index) + 1 if index >= 0 else 1
