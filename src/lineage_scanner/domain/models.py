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
* :class:`DatasetSchema` - the fields of a dataset (table columns, attributes of
  an API payload or a message) as a schema declares them.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from lineage_scanner.domain.linkage import ModuleLinkage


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
    """Column transformation subtypes, as defined by the OpenLineage ``columnLineage`` facet (1-2-0).

    ``DIRECT`` subtypes mean the output value is derived from the input value; ``INDIRECT`` subtypes mean the
    input influences the output (which rows, in which order, under which condition) without flowing into it.
    """

    # DIRECT
    IDENTITY = "IDENTITY"
    TRANSFORMATION = "TRANSFORMATION"
    AGGREGATION = "AGGREGATION"
    # INDIRECT
    JOIN = "JOIN"
    GROUP_BY = "GROUP_BY"
    FILTER = "FILTER"
    SORT = "SORT"
    WINDOW = "WINDOW"
    CONDITIONAL = "CONDITIONAL"

    @property
    def is_indirect(self) -> bool:
        return self not in _DIRECT_TRANSFORMATIONS

    @property
    def lineage_type(self) -> str:
        """``DIRECT`` or ``INDIRECT`` (the OpenLineage ``transformations[].type``)."""
        return "INDIRECT" if self.is_indirect else "DIRECT"


_DIRECT_TRANSFORMATIONS: Final = frozenset(
    {TransformationType.IDENTITY, TransformationType.TRANSFORMATION, TransformationType.AGGREGATION}
)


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
    """A unit of code: a scanned source file, or a task an orchestrator runs from one (``dag_id.task_id``)."""

    namespace: str
    name: str
    language: str = field(default="unknown", compare=False)
    path: str = field(default="", compare=False)
    """Source file, when the job is not the file itself."""
    parent: str = field(default="", compare=False)
    """Job that schedules this one - the DAG of an Airflow task."""
    upstream: tuple[str, ...] = field(default=(), compare=False)
    """Jobs that must finish before this one starts (task dependencies)."""
    title: str = field(default="", compare=False)
    """What people call the job, where its code says: the message of a database migration, the title of a
    workflow (``""``: its name)."""
    entry_point: bool = field(default=False, compare=False)
    """The code says it is run by itself (``if __name__ == "__main__"``), not only by the modules importing it."""

    @property
    def source_path(self) -> str:
        return self.path or self.name

    @property
    def id(self) -> str:
        return f"{self.namespace}::{self.name}"


UNIT_ATTRIBUTE: Final = "unit"
"""Access attribute naming the part of a job it belongs to - a template resource, a Kubernetes object, a
connector. Unexplained writes are only paired with reads of the same unit when co-occurrence is inferred."""

SERVER_ROLE: Final = "server"
"""``role`` attribute of the access to an endpoint by the function that handles its requests."""

SUMMARY_ATTRIBUTE: Final = "summary"
"""Access attribute with what the code says the function does: the first line of its documentation."""

PARAMETERS_ATTRIBUTE: Final = "parameters"
"""Access attribute listing, comma-separated, the path and query parameters of an endpoint or a call of it."""

COLUMNS_ATTRIBUTE: Final = "columns"
"""Access attribute listing, comma-separated, the columns of the dataset the access reads or writes: what an SQL
statement selects, filters by, inserts or sets, what an ORM query names. Absent: the access uses the whole dataset
(or which columns is unknown)."""

CONDITION_ATTRIBUTE: Final = "condition_columns"
"""Access attribute listing, comma-separated, the columns of the dataset a write reads to choose its rows: the
condition of an ``UPDATE`` / ``DELETE`` / ``MERGE``."""

DATASET_LEVEL: Final = ""
"""``ColumnMapping.target_column`` of a mapping that affects the whole target dataset (filters, joins ...)."""


@dataclass(frozen=True, slots=True)
class ColumnMapping:
    """``target_column`` depends on ``source_column`` of the flow source.

    A mapping whose ``target_column`` is :data:`DATASET_LEVEL` affects every row/column of the target - a
    ``WHERE``, ``JOIN``, ``GROUP BY`` or ``ORDER BY`` input (OpenLineage puts these in the facet's ``dataset``).
    """

    target_column: str
    source_column: str
    transformation: TransformationType = TransformationType.IDENTITY

    @property
    def is_dataset_level(self) -> bool:
        return self.target_column == DATASET_LEVEL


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
    scope: str = field(default="", compare=False)
    """The function of the job the data moves in (``""``: not known, or the job as a whole)."""

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.source.id, self.target.id, self.job.id)


@dataclass(frozen=True, slots=True)
class SchemaField:
    """A column of a table, or a top-level field of an API payload or a message, as a schema declares it."""

    name: str
    data_type: str = ""
    """As the schema writes it (``NUMERIC(18,2)``, ``STRING``, ``timestamp``); ``""`` when it gives none."""
    nullable: bool | None = None
    """``None`` when the schema does not say."""
    primary_key: bool = False
    description: str = ""
    references: str = ""
    """The column a foreign key refers to (``users.id``), or only its table (``users``)."""

    def completed(self, other: SchemaField) -> SchemaField:
        """This field, with what it leaves unsaid taken from ``other`` (the description documentation gives)."""
        return SchemaField(
            self.name,
            self.data_type or other.data_type,
            self.nullable if self.nullable is not None else other.nullable,
            self.primary_key or other.primary_key,
            self.description or other.description,
            self.references or other.references,
        )


def merge_fields(
    first: Iterable[SchemaField], second: Iterable[SchemaField], *, add: bool = True
) -> tuple[SchemaField, ...]:
    """The fields of ``first`` completed by those of ``second`` of the same name; then, with ``add``, the others."""
    others = {f.name: f for f in unique_fields(second)}
    merged = [f.completed(others.pop(f.name)) if f.name in others else f for f in unique_fields(first)]
    return (*merged, *others.values()) if add else tuple(merged)


def unique_fields(fields: Iterable[SchemaField]) -> tuple[SchemaField, ...]:
    """The fields in order, one per name (later declarations complete earlier ones)."""
    found: dict[str, SchemaField] = {}
    for item in fields:
        if item.name:
            found[item.name] = found[item.name].completed(item) if item.name in found else item
    return tuple(found.values())


@dataclass(frozen=True, slots=True)
class DatasetSchema:
    """The fields of a dataset and where they are declared (a DDL file, a dbt catalog, an OpenAPI document)."""

    dataset: Dataset
    fields: tuple[SchemaField, ...]
    source: str = ""
    detector: str = ""

    def merged(self, other: DatasetSchema) -> DatasetSchema:
        """Both declarations: this one's fields first, completed and extended by the other's."""
        return replace(self, fields=merge_fields(self.fields, other.fields))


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
    linkage: ModuleLinkage | None = None
    """Symbolic data-flow summary, resolved across modules after extraction (Python modules)."""
    schemas: list[DatasetSchema] = field(default_factory=list)
    """Fields of datasets the file declares (the payloads of an API specification)."""

    def extend(self, other: ExtractionResult) -> None:
        for job in other.jobs:
            if job not in self.jobs:
                self.jobs.append(job)
        self.accesses.extend(other.accesses)
        self.flows.extend(other.flows)
        self.diagnostics.extend(other.diagnostics)
        self.schemas.extend(other.schemas)
        self.linkage = self.linkage or other.linkage

    def deduplicated(self) -> ExtractionResult:
        return ExtractionResult(
            path=self.path,
            language=self.language,
            jobs=list(dict.fromkeys(self.jobs)),
            accesses=_unique(self.accesses),
            flows=_unique(self.flows),
            diagnostics=list(dict.fromkeys(self.diagnostics)),
            linkage=self.linkage,
            schemas=_unique(self.schemas),
        )

    @property
    def is_empty(self) -> bool:
        return not (self.accesses or self.flows or self.diagnostics or self.schemas)


def _unique[T](items: Iterable[T]) -> list[T]:
    return list(dict.fromkeys(items))
