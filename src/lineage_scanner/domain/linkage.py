"""Per-module data-flow summaries, linked across modules after extraction.

Files are analysed independently (in parallel, and cacheable by content). What a file cannot know - what an
imported project function returns or writes, which datasets its parameters name - is kept *symbolic* and
exported as a :class:`ModuleLinkage`. The cross-module linker resolves the symbols once every module is known
(compositional, summary-based analysis in the spirit of Pysa and Amazon's compositional taint analysis).

Symbols (hashable, picklable value objects):

* :class:`~lineage_scanner.domain.models.Dataset` - a concrete dataset,
* :class:`ParamRef` - "whatever the caller passes as parameter ``name`` of ``function``",
* :class:`CallRef` - "whatever the project function called at call site ``key`` returns",
* :class:`AccessRef` - "the dataset(s) the parameterised read ``template`` names", seen through a chain of
  call sites (innermost first) that bind the parameters of the function owning the template.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from lineage_scanner.domain.models import Access, Dataset, DatasetKind, Job, SourceLocation

_PLACEHOLDER: Final = re.compile(r"(?<!\$)\{([A-Za-z_]\w*)\}")


@dataclass(frozen=True, slots=True)
class ParamRef:
    function: str
    name: str


@dataclass(frozen=True, slots=True)
class CallRef:
    key: str


@dataclass(frozen=True, slots=True)
class AccessRef:
    template: str
    calls: tuple[str, ...] = ()


type Symbol = Dataset | ParamRef | CallRef | AccessRef

ORM_DETECTOR: Final = "sqlalchemy.orm"
"""Detector of the accesses to tables through SQLAlchemy models."""
DJANGO_DETECTOR: Final = "django.orm"
"""Detector of the accesses to tables through Django models."""
ORM_DETECTORS: Final = frozenset({ORM_DETECTOR, DJANGO_DETECTOR})


def carries(source: Dataset, write: Access) -> bool:
    """Whether data-flow from ``source`` into ``write`` is a flow of data.

    An application reads rows to check and to refer to them (the parent of a new row, the user of the session)
    far more than to copy them, so a table another table's rows are written after is no source of it. Nor is one
    whose rows only say which others to delete (``DELETE FROM posts WHERE user_id IN ({ids})``).
    """
    chooses = write.detector in ORM_DETECTORS or write.attributes.get("statement", "").upper() == "DELETE"
    return not (chooses and source.kind is DatasetKind.TABLE)


def placeholders(text: str) -> tuple[str, ...]:
    """``{name}`` placeholders of ``text`` (``${ENV}`` excluded), in order of appearance."""
    return tuple(dict.fromkeys(_PLACEHOLDER.findall(text)))


def substitute(text: str, values: Mapping[str, str]) -> str:
    """Replace the placeholders named in ``values``; others are kept."""
    return _PLACEHOLDER.sub(lambda m: values.get(m.group(1), m.group(0)), text)


@dataclass(frozen=True, slots=True)
class TemplateAccess:
    """An access whose dataset is named by parameters of the enclosing function.

    ``text`` holds ``{param}`` placeholders: ``"{path}"`` for ``df.to_parquet(path)``,
    ``"s3://lake/{table}.parquet"``, or a SQL statement (``sql``) such as ``"select * from {table}"``. Call
    sites passing constants let the linker materialise the real dataset there.
    """

    id: str
    function: str
    text: str
    params: tuple[str, ...]
    accesses: tuple[Access, ...]
    """The accesses found inside the function, named by placeholders (``warehouse://{table}``, ``dynamic://``)."""
    kind: DatasetKind = DatasetKind.UNKNOWN
    sql: bool = False
    system: str | None = None
    namespace: str | None = None
    origin: str = ""
    """The call holding the access; templates of one call (``upload_file(src, bucket, key)``) move data together."""

    @property
    def access(self) -> Access:
        """Representative access: job, location, detector and confidence of the original call."""
        return self.accesses[0]

    @property
    def reads(self) -> bool:
        return any(access.mode.reads for access in self.accesses)

    @property
    def writes(self) -> bool:
        return any(access.mode.writes for access in self.accesses)


@dataclass(frozen=True, slots=True)
class SymbolicWrite:
    """A write whose inputs - or, for ``template`` writes, whose target - are only known after linking."""

    access: Access
    dependencies: frozenset[Symbol]
    template: str | None = None


@dataclass(frozen=True, slots=True)
class FunctionSummary:
    name: str
    params: tuple[str, ...] = ()
    is_method: bool = False
    returns: frozenset[Symbol] = frozenset()
    writes: tuple[SymbolicWrite, ...] = ()
    templates: tuple[TemplateAccess, ...] = ()


@dataclass(frozen=True, slots=True)
class LinkArgument:
    """A call argument as the linker needs it: its taint, its string value, or the caller parameter it is."""

    position: int | None
    keyword: str | None
    taint: frozenset[Symbol] = frozenset()
    value: str | None = None
    parameter: str | None = None

    def text(self) -> str | None:
        """String bound to the callee parameter, in terms of the caller's parameters."""
        return "{" + self.parameter + "}" if self.parameter else self.value


@dataclass(frozen=True, slots=True)
class LinkCall:
    """A call from ``caller`` to the project function ``target`` (fully qualified names)."""

    key: str
    caller: str
    target: str
    arguments: tuple[LinkArgument, ...]
    job: Job
    location: SourceLocation
    bound: bool = False
    """Called on an instance (``obj.method(...)``): the first parameter is ``self``."""


@dataclass(frozen=True, slots=True)
class ModuleLinkage:
    module: str
    functions: tuple[FunctionSummary, ...] = ()
    calls: tuple[LinkCall, ...] = ()
    exports: tuple[tuple[str, str], ...] = ()
    """Imported project names (alias -> qualified name), to follow re-exports such as ``pkg/__init__.py``."""

    @property
    def is_empty(self) -> bool:
        return not (self.functions or self.calls or self.exports)
