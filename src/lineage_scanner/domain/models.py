"""Core, framework-free domain model.

Every object here is an immutable value object so results can be cached,
hashed, de-duplicated and safely shipped between worker processes.

Terminology follows the OpenLineage object model:

* :class:`Dataset` - anything data is read from / written to (table, file,
  bucket object, API endpoint, topic, vendor feed ...). Identity is the pair
  ``(namespace, name)``.
* :class:`Job` - a unit of code that touches datasets (a source file).
* :class:`Access` - a single observed interaction between a job and a dataset.
* :class:`Flow` - a derived ``dataset -> dataset`` edge, optionally carrying
  column level lineage.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Final


class DatasetKind(StrEnum):
    """Coarse classification of a data asset."""

    TABLE = "table"
    FILE = "file"
    OBJECT_STORE = "object_store"
    API = "api"
    STREAM = "stream"
    QUEUE = "queue"
    DATABASE = "database"
    MARKET_DATA = "market_data"
    UNKNOWN = "unknown"


class AccessMode(StrEnum):
    """How a job interacts with a dataset."""

    READ = "read"
    WRITE = "write"
    READ_WRITE = "read_write"
    REFERENCE = "reference"

    @property
    def reads(self) -> bool:
        return self in (AccessMode.READ, AccessMode.READ_WRITE)

    @property
    def writes(self) -> bool:
        return self in (AccessMode.WRITE, AccessMode.READ_WRITE)


class TransformationType(StrEnum):
    """Column transformation subtypes (OpenLineage ``DIRECT`` subtypes)."""

    IDENTITY = "IDENTITY"
    TRANSFORMATION = "TRANSFORMATION"
    AGGREGATION = "AGGREGATION"


class Severity(StrEnum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


class Confidence:
    """Named confidence levels used across detectors (0.0 - 1.0)."""

    CERTAIN: Final = 1.0
    HIGH: Final = 0.9
    MEDIUM: Final = 0.6
    LOW: Final = 0.35
    SPECULATIVE: Final = 0.2


class Attributes(Mapping[str, str]):
    """Immutable, hashable and picklable string mapping (safe to ship to worker processes)."""

    __slots__ = ("_items",)

    def __init__(self, items: Mapping[str, str] | Iterable[tuple[str, str]] = ()) -> None:
        pairs = items.items() if isinstance(items, Mapping) else items
        self._items: tuple[tuple[str, str], ...] = tuple(sorted(pairs))

    def __getitem__(self, key: str) -> str:
        for name, value in self._items:
            if name == key:
                return value
        raise KeyError(key)

    def __iter__(self) -> Iterator[str]:
        return (name for name, _ in self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __hash__(self) -> int:
        return hash(self._items)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Attributes):
            return self._items == other._items
        return isinstance(other, Mapping) and dict(self._items) == dict(other)

    def __repr__(self) -> str:
        return f"Attributes({dict(self._items)!r})"

    def __reduce__(self) -> tuple[type[Attributes], tuple[tuple[tuple[str, str], ...]]]:
        return (Attributes, (self._items,))


_EMPTY: Final = Attributes()


def freeze_attributes(values: Mapping[str, str | None] | None) -> Attributes:
    """Return an immutable mapping without ``None`` values."""
    if not values:
        return _EMPTY
    return Attributes({k: v for k, v in values.items() if v is not None})


@dataclass(frozen=True, slots=True, order=True)
class Dataset:
    """A data asset identified by ``namespace`` + ``name``.

    ``kind`` is deliberately *not* part of the identity: the same S3 object
    discovered by a Terraform file and by a Python script must collapse into a
    single node.
    """

    namespace: str
    name: str
    kind: DatasetKind = field(default=DatasetKind.UNKNOWN, compare=False)

    @property
    def id(self) -> str:
        """Human readable, collision free identifier (``s3://bucket/key``, ``file:///abs/path``)."""
        if "://" in self.namespace:
            return f"{self.namespace.rstrip('/')}/{self.name.lstrip('/')}"
        return f"{self.namespace}://{self.name}"

    @property
    def is_dynamic(self) -> bool:
        return self.namespace == "dynamic"

    def __str__(self) -> str:
        return self.id


@dataclass(frozen=True, slots=True, order=True)
class SourceLocation:
    path: str
    line: int = 0
    column: int = 0

    def __str__(self) -> str:
        return f"{self.path}:{self.line}" if self.line else self.path


@dataclass(frozen=True, slots=True, order=True)
class Job:
    """A unit of code. One job per scanned source file."""

    namespace: str
    name: str
    language: str = field(default="unknown", compare=False)

    @property
    def id(self) -> str:
        return f"{self.namespace}::{self.name}"


@dataclass(frozen=True, slots=True)
class ColumnMapping:
    """``target_column`` is derived from ``source_column`` of the flow source."""

    target_column: str
    source_column: str
    transformation: TransformationType = TransformationType.IDENTITY


@dataclass(frozen=True, slots=True)
class Access:
    """A job reads, writes or references a dataset at a code location."""

    dataset: Dataset
    mode: AccessMode
    job: Job
    location: SourceLocation
    detector: str
    confidence: float = Confidence.MEDIUM
    evidence: str = ""
    attributes: Attributes = field(default=_EMPTY, compare=False)


@dataclass(frozen=True, slots=True)
class Flow:
    """Data moves from ``source`` to ``target`` through ``job``."""

    source: Dataset
    target: Dataset
    job: Job
    location: SourceLocation
    detector: str
    confidence: float = Confidence.MEDIUM
    columns: tuple[ColumnMapping, ...] = ()

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.source.id, self.target.id, self.job.id)


@dataclass(frozen=True, slots=True)
class Diagnostic:
    location: SourceLocation
    message: str
    severity: Severity = Severity.WARNING
    source: str = ""


@dataclass(slots=True)
class ExtractionResult:
    """Everything an extractor learned about a single file."""

    path: str
    language: str
    jobs: list[Job] = field(default_factory=list)
    accesses: list[Access] = field(default_factory=list)
    flows: list[Flow] = field(default_factory=list)
    diagnostics: list[Diagnostic] = field(default_factory=list)

    def extend(self, other: ExtractionResult) -> None:
        for job in other.jobs:
            if job not in self.jobs:
                self.jobs.append(job)
        self.accesses.extend(other.accesses)
        self.flows.extend(other.flows)
        self.diagnostics.extend(other.diagnostics)

    def deduplicated(self) -> ExtractionResult:
        return ExtractionResult(
            path=self.path,
            language=self.language,
            jobs=list(dict.fromkeys(self.jobs)),
            accesses=_unique(self.accesses),
            flows=_unique(self.flows),
            diagnostics=list(dict.fromkeys(self.diagnostics)),
        )

    @property
    def is_empty(self) -> bool:
        return not (self.accesses or self.flows or self.diagnostics)


def _unique[T](items: Iterable[T]) -> list[T]:
    return list(dict.fromkeys(items))
