"""Language-neutral intermediate representation of source code.

Frontends (Python ``ast``, tree-sitter, the universal lexer) translate source
code into a :class:`CodeModel`. Everything downstream - rule matching, literal
classification and data-flow inference - only ever sees this model, which is
what makes the analysis language agnostic.

Events (calls, assignments, returns) carry a monotonically increasing ``id``
in *evaluation order* (inner calls before outer calls), which is what the
taint-based flow inference relies on.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Protocol

if TYPE_CHECKING:
    from lineage_scanner.analysis.code.orchestration import Dag

MODULE_SCOPE: Final = "<module>"


@dataclass(frozen=True, slots=True)
class Argument:
    """A call argument, with its statically resolved value when possible."""

    value: str | None
    position: int | None = None
    keyword: str | None = None
    values: tuple[str, ...] = ()
    static: bool = True
    names: frozenset[str] = frozenset()
    inputs: frozenset[int] = frozenset()
    expression: str = ""
    line: int = 0
    literals: tuple[str, ...] = ()

    @property
    def candidates(self) -> tuple[str, ...]:
        """All concrete values this argument may take (list literals expand)."""
        if self.values:
            return self.values
        return (self.value,) if self.value is not None else ()


@dataclass(frozen=True, slots=True)
class CallSite:
    id: int
    callee: str
    arguments: tuple[Argument, ...] = ()
    line: int = 0
    column: int = 0
    scope: str = MODULE_SCOPE
    receiver_arguments: tuple[Argument, ...] = ()
    names: frozenset[str] = frozenset()
    inputs: frozenset[int] = frozenset()
    text: str = ""
    via_attribute: bool = False
    qualified: bool = False
    """``callee`` was resolved through an import or a tracked instance (it names a module-level symbol)."""

    def argument(self, position: int | None = None, keyword: str | None = None) -> Argument | None:
        """Find an argument by keyword first, then by position."""
        if keyword is not None:
            lowered = keyword.lower()
            for arg in self.arguments:
                if arg.keyword is not None and arg.keyword.lower() == lowered:
                    return arg
        if position is not None:
            for arg in self.arguments:
                if arg.keyword is None and arg.position == position:
                    return arg
        return None

    def receiver_argument(self, position: int) -> Argument | None:
        for arg in self.receiver_arguments:
            if arg.keyword is None and arg.position == position:
                return arg
        return None


@dataclass(frozen=True, slots=True)
class Assignment:
    id: int
    targets: tuple[str, ...]
    scope: str = MODULE_SCOPE
    names: frozenset[str] = frozenset()
    inputs: frozenset[int] = frozenset()
    value: str | None = None
    line: int = 0


@dataclass(frozen=True, slots=True)
class Return:
    id: int
    scope: str
    names: frozenset[str] = frozenset()
    inputs: frozenset[int] = frozenset()
    line: int = 0


@dataclass(frozen=True, slots=True)
class FunctionDef:
    scope: str
    name: str
    params: tuple[str, ...] = ()
    line: int = 0
    class_name: str | None = None
    annotations: tuple[tuple[str, str], ...] = ()
    """``(parameter, annotation)`` pairs, as the source writes them."""

    @property
    def is_method(self) -> bool:
        return self.class_name is not None and bool(self.params) and self.params[0] in {"self", "cls"}


@dataclass(frozen=True, slots=True)
class StringLiteral:
    value: str
    line: int
    scope: str = MODULE_SCOPE


type Event = CallSite | Assignment | Return


@dataclass(slots=True)
class CodeModel:
    language: str
    calls: list[CallSite] = field(default_factory=list)
    assignments: list[Assignment] = field(default_factory=list)
    returns: list[Return] = field(default_factory=list)
    functions: list[FunctionDef] = field(default_factory=list)
    literals: list[StringLiteral] = field(default_factory=list)
    diagnostics: list[str] = field(default_factory=list)
    imports: dict[str, str] = field(default_factory=dict)
    """Local alias -> fully qualified imported name (``load`` -> ``etl.io.load``)."""
    dags: tuple[Dag, ...] = ()
    """Airflow DAGs defined by the module (Python frontend)."""
    entry_point: bool = False
    """The module runs by itself (``if __name__ == "__main__"``, a command of Django's ``manage.py``; Python
    frontend)."""

    def events(self) -> list[Event]:
        merged: list[Event] = [*self.calls, *self.assignments, *self.returns]
        return sorted(merged, key=lambda event: event.id)

    @property
    def supports_dataflow(self) -> bool:
        """Frontends that emit assignments allow precise taint analysis."""
        return bool(self.assignments or self.returns)


class FrontendError(Exception):
    """Raised when a frontend cannot parse a file (callers may fall back)."""


class Frontend(Protocol):
    """Port: turns source text into a :class:`CodeModel`."""

    name: str

    def parse(self, source: str, path: str) -> CodeModel: ...
