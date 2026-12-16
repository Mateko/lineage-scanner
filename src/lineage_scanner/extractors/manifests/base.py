"""Document interpreters: structured knowledge of well-known configuration documents (Strategy).

The configuration extractor parses a file into documents and offers each one to the interpreters in order;
the first that ``matches`` records what the document declares - data stores, the pipes between them, SQL -
and returns the part of the document it did not explain. Only that remainder goes through the generic
key / value analysis, so a fact is never reported twice under two names.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, ClassVar

from lineage_scanner.analysis.iac.documents import Tagged, lookup, mappings, plain, split_list, text
from lineage_scanner.analysis.sql.mapper import SqlContext, SqlFindings
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import (
    UNIT_ATTRIBUTE,
    Access,
    AccessMode,
    Confidence,
    Dataset,
    ExtractionResult,
    Flow,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.extractors.base import line_of

if TYPE_CHECKING:
    from lineage_scanner.extractors.base import ExtractionContext, Extractor

__all__ = [
    "Findings", "Interpreter", "Part", "Tagged", "lookup", "mappings", "plain", "split_list", "text",
]  # fmt: skip


class Findings:
    """Collects what interpreters recognise in one file, attributed to the file's job."""

    def __init__(self, extractor: Extractor, file: SourceFile, content: str, result: ExtractionResult) -> None:
        self._extractor = extractor
        self.file = file
        self.content = content
        self.result = result
        self._unit: str | None = None
        self._job: Job | None = None

    @property
    def context(self) -> ExtractionContext:
        return self._extractor.context

    @contextmanager
    def unit(self, name: str) -> Iterator[None]:
        """Findings recorded inside belong to ``name`` (see :data:`UNIT_ATTRIBUTE`)."""
        outer, self._unit = self._unit, name
        try:
            yield
        finally:
            self._unit = outer

    @contextmanager
    def job(self, job: Job) -> Iterator[Job]:
        """Findings recorded inside belong to ``job`` (an orchestrated task) instead of the file's job."""
        if all(existing.id != job.id for existing in self.result.jobs):
            self.result.jobs.append(job)
        outer, self._job = self._job, job
        try:
            yield job
        finally:
            self._job = outer

    def file_job(self) -> Job:
        return self._extractor.job(self.file)

    def read(self, path: str) -> str | None:
        """A repository file named by the document (``None`` when unavailable)."""
        files = self.context.files
        return files.read(path) if files is not None else None

    def line(self, *needles: object) -> int:
        """Line of the first needle present in the file (1 when none is)."""
        for needle in needles:
            text = str(needle) if needle is not None else ""
            if text and text in self.content:
                return line_of(self.content, text)
        return 1

    def key_line(self, key: str) -> int:
        """Line where ``key`` is defined as a mapping key (YAML / JSON ``key:``, HCL ``key =``)."""
        match = re.search(rf"""(?m)^[ \t-]*["']?{re.escape(key)}["']?[ \t]*(?::|=(?!=))""", self.content)
        return self.content.count("\n", 0, match.start()) + 1 if match else self.line(key)

    def access(
        self,
        dataset: Dataset,
        mode: AccessMode,
        line: int,
        *,
        detector: str,
        confidence: float = Confidence.HIGH,
        snippet: str = "",
        attributes: Mapping[str, str | None] | None = None,
    ) -> None:
        access = self._extractor.access(
            self.file, dataset, mode, line, detector=detector, confidence=confidence, snippet=snippet,
            attributes={**(attributes or {}), UNIT_ATTRIBUTE: self._unit},
        )  # fmt: skip
        self.result.accesses.append(access if self._job is None else replace(access, job=self._job))

    def transfer(
        self,
        source: Dataset,
        target: Dataset,
        line: int,
        *,
        detector: str,
        confidence: float = Confidence.HIGH,
        snippet: str = "",
        attributes: Mapping[str, str | None] | None = None,
    ) -> None:
        """``source`` is moved into ``target``: a read, a write and the flow between them."""
        if source == target:
            return
        common = {"detector": detector, "confidence": confidence, "snippet": snippet, "attributes": attributes}
        self.access(source, AccessMode.READ, line, **common)  # type: ignore[arg-type]
        self.access(target, AccessMode.WRITE, line, **common)  # type: ignore[arg-type]
        self.flow(source, target, line, detector=detector, confidence=confidence)

    def flow(self, source: Dataset, target: Dataset, line: int, *, detector: str, confidence: float) -> None:
        """Only the flow - for sources and targets that are already recorded as accesses."""
        if source != target:
            location = SourceLocation(self.file.relative_path, line)
            job = self._job or self._extractor.job(self.file)
            self.result.flows.append(Flow(source, target, job, location, detector, confidence))

    def sql(
        self, sql: str, line: int, *, detector: str, system: str | None = None, dialect: str | None = None,
        relative: bool = True,
    ) -> SqlFindings:  # fmt: skip
        """Map SQL found in the document; ``system`` is the namespace of its tables, ``dialect`` its engine's.

        ``relative``: ``line`` is where the SQL text starts and its lines map onto the file.
        """
        return self._record(self.context.sql.map_sql(sql, self._sql_context(line, detector, system, dialect, relative)))

    def derive(
        self, name: str, query: str, line: int, *, detector: str, system: str | None = None,
        dialect: str | None = None, relative: bool = True,
    ) -> SqlFindings:  # fmt: skip
        """``query`` defines the relation ``name`` - a view, a materialized view, a scheduled query's table."""
        context = self._sql_context(line, detector, system, dialect, relative)
        return self._record(self.context.sql.map_derived(name, query, context))

    def _sql_context(
        self, line: int, detector: str, system: str | None, dialect: str | None, relative: bool
    ) -> SqlContext:
        return SqlContext(
            self._job or self._extractor.job(self.file), self.file.relative_path, line, detector, Confidence.HIGH,
            system=system, relative_lines=relative, dialect=dialect,
        )  # fmt: skip

    def _record(self, findings: SqlFindings) -> SqlFindings:
        findings.accesses[:] = [self.within_unit(a) for a in findings.accesses]
        self.result.accesses.extend(findings.accesses)
        self.result.flows.extend(findings.flows)
        return findings

    def within_unit(self, access: Access, unit: str | None = None) -> Access:
        name = unit or self._unit
        if name is None:
            return access
        return replace(access, attributes=freeze_attributes({**access.attributes, UNIT_ATTRIBUTE: name}))


@dataclass(frozen=True, slots=True)
class Part:
    """A piece of a document left for generic analysis; what is found in it belongs to ``unit``."""

    node: Any
    unit: str | None = None


class Interpreter(ABC):
    """Strategy for one family of configuration documents."""

    name: ClassVar[str] = "interpreter"

    @abstractmethod
    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool: ...

    @abstractmethod
    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        """Record what ``document`` declares; return the parts it leaves for generic analysis."""
