"""Rows the framework gives a handler, and what of them it answers with.

``current_user: User = Depends(get_current_user)`` hands a handler of FastAPI a row of the table of ``User`` that
another function has read. Where the handler returns it - whole, or attribute by attribute
(``UserOut(email=current_user.email)``) -, columns of that table are in the response:

* a row returned as it is has the attributes of the response model; where none is declared, all its columns;
* what a constructor, a dict or a variable passes on is followed, with the attribute it is passed on as;
* a row that is compared, given to a query or to a function of the code base is not followed: it is there used for
  something (a permission), and a flow would only be a guess.

Reading is by :mod:`ast` and does not mind the order of statements; a parameter that is assigned another value is no
longer the row it was given.
"""

from __future__ import annotations

import ast
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final

from lineage_scanner.analysis.code.declarations import PythonModule, keywords, last
from lineage_scanner.analysis.code.payload_models import Find, PayloadModel, model_attributes, payload_model

if TYPE_CHECKING:
    from lineage_scanner.analysis.code.application import OrmModel

_VALIDATORS: Final = frozenset({"model_validate", "from_orm", "parse_obj", "validate"})
"""Class methods of a payload model that read the attributes of what they are given."""
_DUMPS: Final = frozenset({"model_dump", "dict", "copy", "model_copy", "_asdict", "to_dict", "as_dict"})
_CONVERSIONS: Final = frozenset({
    "str", "int", "float", "list", "dict", "tuple", "set", "sorted", "jsonable_encoder", "jsonify", "JSONResponse",
    "ORJSONResponse", "UJSONResponse",
})  # fmt: skip
"""Functions whose result holds what they are given."""
_UNTYPED: Final = frozenset({"dict", "Dict", "Mapping", "Any", "object", "JSONResponse", "Response"})
"""Annotations that leave every attribute in the response."""
_MAX_DEPTH: Final = 12
DEPENDENCY_DETECTOR: Final = "web.dependency"
"""Rows a dependency gives a handler that returns them."""

type Function = ast.FunctionDef | ast.AsyncFunctionDef


@dataclass(frozen=True, slots=True)
class GivenRow:
    """A row a handler is given and returns."""

    model: str
    """Qualified name of its class."""
    columns: tuple[tuple[str, str], ...] = ()
    """``(column, attribute of the response)``; ``()``: which ones is not known."""


@dataclass(frozen=True, slots=True)
class Answer:
    """What a handler declares of its response."""

    annotation: ast.expr | None
    include: frozenset[str] | None = None
    exclude: frozenset[str] = frozenset()
    """FastAPI's ``response_model_include`` and ``response_model_exclude``."""

    @classmethod
    def of(cls, annotation: ast.expr | None, given: Mapping[str, ast.expr]) -> Answer:
        include = _strings(given.get("response_model_include"))
        return cls(annotation, include or None, _strings(given.get("response_model_exclude")))

    def keeps(self, name: str) -> bool:
        return name not in self.exclude and (self.include is None or name in self.include)


@dataclass(frozen=True, slots=True)
class _Sent:
    """A part of a value that comes from a row."""

    parameter: str
    attribute: str = ""
    """Of the row (``""``: all of it)."""
    field: str = ""
    """What the value holds it as (``""``: it is the value)."""
    without: frozenset[str] = frozenset()
    unknown: bool = False
    """The row went through a class the code base does not declare."""

    @property
    def whole(self) -> bool:
        return not self.attribute


def returned_rows(
    function: Function, rows: Mapping[str, OrmModel], answer: Answer, module: PythonModule, find: Find
) -> tuple[GivenRow, ...]:
    """What ``function`` returns of ``rows``, the models of the rows its parameters are given."""
    values = _Values(function, rows, module, find)
    sent = [s for node in values.returns for s in values.of(node)]
    response = payload_model(answer.annotation, module.name, module.aliases, find)
    untyped = response is None and _is_untyped(answer.annotation)
    columns: dict[str, dict[tuple[str, str], None]] = {}
    unclear: set[str] = set()
    for part in sent:
        model = rows[part.parameter]
        pairs = None if part.unknown else _columns(part, model, response, answer, find, untyped=untyped)
        if pairs is None:
            columns.setdefault(model.name, {})
            unclear.add(model.name)
        elif pairs:
            columns.setdefault(model.name, {}).update(dict.fromkeys(pairs))
    return tuple(GivenRow(name, () if name in unclear else tuple(found)) for name, found in columns.items())


def _columns(
    part: _Sent, model: OrmModel, response: PayloadModel | None, answer: Answer, find: Find, *, untyped: bool
) -> list[tuple[str, str]] | None:
    """The columns ``part`` puts into the response, each with its attribute there (``None``: not known)."""
    declared = model_attributes(response, find) if response is not None else None
    if part.field and (not answer.keeps(part.field) or (declared is not None and part.field not in declared)):
        return []  # the response model leaves it out
    if not part.whole:
        name = part.field or part.attribute
        column = model.column(part.attribute)
        return [(column, name)] if column is not None else []
    if part.field and declared is not None:
        held, owner = declared[part.field]
        inner = find(held.item, owner) if held.item else None
        if inner is None:
            return None
        names: Iterable[str] = model_attributes(inner, find)
    elif declared is not None:
        names = declared
    elif untyped:
        names = [attribute for attribute, _ in model.columns]
    else:
        return None
    found = ((model.column(n), part.field or n) for n in names if n not in part.without)
    return [(column, name) for column, name in found if column is not None and answer.keeps(name)]


class _Values:
    """What the values of a function hold of the rows it is given."""

    def __init__(self, function: Function, rows: Mapping[str, OrmModel], module: PythonModule, find: Find) -> None:
        self._module = module
        self._find = find
        self._assigned: dict[str, list[tuple[str, ast.expr]]] = defaultdict(list)
        """Name -> what is assigned to it, or to an attribute or a key of it."""
        self.returns: list[ast.expr] = []
        bound: set[str] = set()
        for node in _own(function):
            if isinstance(node, ast.Return) and node.value is not None:
                self.returns.append(node.value)
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
                bound.add(node.id)
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    self._assign(target, node.value)
            elif isinstance(node, ast.AnnAssign | ast.NamedExpr) and node.value is not None:
                self._assign(node.target, node.value)
        self._given = rows.keys() - bound

    def _assign(self, target: ast.expr, value: ast.expr) -> None:
        if isinstance(target, ast.Name):
            self._assigned[target.id].append(("", value))
        elif isinstance(target, ast.Attribute) and isinstance(target.value, ast.Name):
            self._assigned[target.value.id].append((target.attr, value))
        elif isinstance(target, ast.Subscript) and isinstance(target.value, ast.Name) and _text(target.slice):
            self._assigned[target.value.id].append((_text(target.slice), value))

    def of(self, node: ast.expr | None, depth: int = 0) -> list[_Sent]:
        if node is None or depth > _MAX_DEPTH:
            return []
        return list(dict.fromkeys(self._of(node, depth + 1)))

    def _of(self, node: ast.expr, depth: int) -> Iterator[_Sent]:
        match node:
            case ast.Name(id=name) if name in self._given:
                yield _Sent(name)
            case ast.Name(id=name):
                for field, assigned in self._assigned.get(name, ()):
                    yield from _as(field, self.of(assigned, depth))
            case ast.Attribute(value=owner, attr=name):
                if name != "__dict__":
                    yield from _part(name, self.of(owner, depth))
                else:
                    yield from self.of(owner, depth)
            case ast.Subscript(value=owner, slice=key):
                held = self.of(owner, depth)
                yield from _part(_text(key), held) if _text(key) else held
            case ast.Call():
                yield from self._call(node, depth)
            case ast.Dict(keys=keys, values=values):
                for entry, held_as in zip(values, keys, strict=True):
                    yield from _as(_text(held_as), self.of(entry, depth))
            case ast.List(elts=parts) | ast.Tuple(elts=parts) | ast.Set(elts=parts) | ast.BoolOp(values=parts):
                for part in parts:
                    yield from self.of(part, depth)
            case ast.JoinedStr(values=parts):
                for part in parts:
                    yield from self.of(part, depth)
            case ast.ListComp(elt=element) | ast.SetComp(elt=element) | ast.GeneratorExp(elt=element):
                yield from self.of(element, depth)
            case ast.IfExp(body=first, orelse=second) | ast.BinOp(left=first, right=second):
                yield from self.of(first, depth)
                yield from self.of(second, depth)
            case ast.Await(value=value) | ast.Starred(value=value) | ast.NamedExpr(value=value):
                yield from self.of(value, depth)
            case ast.FormattedValue(value=value):
                yield from self.of(value, depth)

    def _call(self, call: ast.Call, depth: int) -> Iterator[_Sent]:
        name = last(call.func)
        if isinstance(call.func, ast.Attribute):
            if name in _VALIDATORS:
                held = [s for a in call.args[:1] for s in self.of(a, depth)]
                held += self.of(keywords(call).get("update"), depth)
                yield from self._through(call.func.value, held)
                return
            held = self.of(call.func.value, depth)
            if held:
                yield from self._method(call, name, held)
                return
        if name in _CONVERSIONS:
            for argument in call.args:
                yield from self.of(argument, depth)
            yield from self._keywords(call, depth, content=name != "dict")
        elif name[:1].isupper():  # a class: UserOut(email=user.email)
            yield from self._through(call.func, list(self._keywords(call, depth)))

    def _keywords(self, call: ast.Call, depth: int, *, content: bool = False) -> Iterator[_Sent]:
        for keyword in call.keywords:
            plain = keyword.arg is None or (content and keyword.arg == "content")
            yield from _as("" if plain else str(keyword.arg), self.of(keyword.value, depth))

    @staticmethod
    def _method(call: ast.Call, name: str, held: list[_Sent]) -> Iterator[_Sent]:
        """A method of a value that holds parts of a row: ``user.model_dump(...)``, ``user.email.lower()``."""
        if name in _DUMPS:
            given = keywords(call)
            include, exclude = _strings(given.get("include")), _strings(given.get("exclude"))
            for part in held:
                if part.whole and not part.field and include:
                    yield from (_Sent(part.parameter, n, n) for n in sorted(include - part.without))
                elif part.whole and not part.field:
                    yield replace(part, without=part.without | exclude)
                elif part.field not in exclude and (not include or part.field in include):
                    yield part
        elif name == "get" and call.args and _text(call.args[0]):
            yield from _part(_text(call.args[0]), held)
        else:
            yield from (part for part in held if not part.whole and not part.field)

    def _through(self, cls: ast.expr, held: list[_Sent]) -> Iterator[_Sent]:
        """What an object of a class holds of the values it is made from: the attributes the class declares."""
        model = self._find(self._module.qualified(cls), self._module.name) if held else None
        names = model_attributes(model, self._find) if model is not None else None
        for part in held:
            if part.field:
                if names is None or part.field in names:
                    yield part
            elif not part.whole:
                yield part
            elif names is None:
                yield replace(part, unknown=True)
            else:
                yield from (_Sent(part.parameter, n, n) for n in names if n not in part.without)


def _as(field: str, parts: Iterable[_Sent]) -> Iterator[_Sent]:
    """``parts`` held as ``field``."""
    for part in parts:
        yield replace(part, field=field) if field else part


def _part(name: str, parts: Iterable[_Sent]) -> Iterator[_Sent]:
    """The attribute or key ``name`` of a value that holds ``parts``."""
    for part in parts:
        if part.field == name:
            yield replace(part, field="")
        elif part.whole and not part.field and name not in part.without:
            yield replace(part, attribute=name, without=frozenset())


def _own(function: Function) -> Iterator[ast.AST]:
    """The nodes of a function, but for those of the functions in it."""
    pending: list[ast.AST] = list(function.body)
    while pending:
        node = pending.pop(0)
        yield node
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.ClassDef):
            pending.extend(ast.iter_child_nodes(node))


def _is_untyped(annotation: ast.expr | None) -> bool:
    if isinstance(annotation, ast.Subscript):
        annotation = annotation.value
    none = isinstance(annotation, ast.Constant) and annotation.value is None
    return annotation is None or none or last(annotation) in _UNTYPED


def _text(node: ast.expr | None) -> str:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""


def _strings(node: ast.expr | None) -> frozenset[str]:
    parts = node.elts if isinstance(node, ast.Set | ast.List | ast.Tuple) else []
    return frozenset(text for part in parts if (text := _text(part)))
