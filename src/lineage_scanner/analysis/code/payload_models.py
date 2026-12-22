"""The fields of API payloads Python code declares: Pydantic and SQLModel models, the keys of the dicts handlers return.

A model is read as its framework documents it in OpenAPI, so an endpoint found in code and the same endpoint in a
specification have the same attributes (:mod:`lineage_scanner.analysis.payloads`): ``Optional[datetime] = None`` is a
nullable ``timestamp``, ``Field(max_length=32)`` a ``varchar(32)``, ``List[OrderLine]`` an ``array``, another model its
name. Fields are inherited, also from models of other modules. An envelope - ``items`` and a ``total`` - is the
items it carries.
"""

from __future__ import annotations

import ast
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import Final

from lineage_scanner.domain.models import SchemaField, unique_fields

_TYPES: Final = {
    "str": "string", "EmailStr": "string", "SecretStr": "string", "AnyUrl": "string", "HttpUrl": "string",
    "constr": "string", "Literal": "string", "int": "integer", "conint": "integer", "PositiveInt": "integer",
    "NonNegativeInt": "integer", "float": "decimal", "Decimal": "decimal", "confloat": "decimal",
    "condecimal": "decimal", "bool": "boolean", "datetime": "timestamp", "AwareDatetime": "timestamp",
    "date": "date", "time": "time", "timedelta": "duration", "UUID": "uuid", "UUID4": "uuid", "bytes": "binary",
    "dict": "object", "Dict": "object", "Mapping": "object", "Any": "", "object": "",
}  # fmt: skip
_COLLECTIONS: Final = frozenset({
    "list", "List", "set", "Set", "frozenset", "FrozenSet", "tuple", "Tuple", "Sequence", "Iterable", "Collection",
})  # fmt: skip
_WRAPPERS: Final = frozenset({"Annotated", "Page", "LimitOffsetPage", "CursorPage", "Paginated"})
_COUNTERS: Final = frozenset({
    "total", "count", "page", "size", "pages", "limit", "offset", "skip", "per_page", "page_size", "has_more",
    "has_next", "next", "next_cursor", "cursor", "previous",
})  # fmt: skip
"""Fields that say where in a list a page is."""
_ACKNOWLEDGEMENTS: Final = frozenset({"message", "detail", "ok", "success", "error", "result", "deleted"})
"""Keys of an answer that only says the request was handled."""
_MAX_BASES: Final = 8


@dataclass(frozen=True, slots=True)
class PayloadField:
    field: SchemaField
    item: str = ""
    """The model the field holds, as its module names it (``""``: a value)."""
    many: bool = False


@dataclass(frozen=True, slots=True)
class PayloadModel:
    name: str
    """Qualified name of the class."""
    module: str
    bases: tuple[str, ...] = ()
    fields: tuple[PayloadField, ...] = ()


type Find = Callable[[str, str], PayloadModel | None]
"""The model a name stands for in a module."""


def payload_classes(tree: ast.Module, module: str, aliases: Mapping[str, str]) -> Iterator[PayloadModel]:
    """The classes of a module with annotated fields: whether they are payloads is decided by who uses them."""
    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        bases = tuple(_named(base, aliases) for base in node.bases if _named(base, aliases))
        fields = tuple(
            _field(statement, aliases)
            for statement in node.body
            if isinstance(statement, ast.AnnAssign)
            and isinstance(statement.target, ast.Name)
            and not statement.target.id.startswith("_")
            and statement.target.id != "model_config"
            and _type_of(statement.annotation)[0] != "ClassVar"
            and not (isinstance(statement.value, ast.Call) and _last(statement.value.func) == "Relationship")
        )
        if bases or fields:
            yield PayloadModel(f"{module}.{node.name}", module, bases, fields)


def payload_fields(annotation: ast.expr | None, module: str, aliases: Mapping[str, str], find: Find) -> Fields:
    """The fields of what an annotation describes: a model, or a list of one (``()``: no model the code declares)."""
    model = payload_model(annotation, module, aliases, find)
    return _model_fields(model, find) if model is not None else ()


def payload_model(
    annotation: ast.expr | None, module: str, aliases: Mapping[str, str], find: Find
) -> PayloadModel | None:
    """The model an annotation names, by itself or in a list (``None``: none the code declares)."""
    if annotation is None:
        return None
    node, _ = _inner(annotation)
    if isinstance(node, ast.Subscript) and _last(node.value) in _COLLECTIONS | _WRAPPERS:
        elements = node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]
        return payload_model(elements[0], module, aliases, find) if elements else None
    return find(_named(node, aliases), module)


def model_attributes(model: PayloadModel, find: Find) -> dict[str, tuple[PayloadField, str]]:
    """The fields of a model by name, inherited ones too, each with the module that declares it."""
    return {field.field.name: (field, owner) for field, owner in _all_fields(model, find, 0)}


type Fields = tuple[SchemaField, ...]


def annotated_field(name: str, annotation: ast.expr | None, default: ast.expr | None = None) -> SchemaField:
    """A parameter or a field as an attribute of an API."""
    data_type, nullable = _type_of(annotation) if annotation is not None else ("", False)
    field = SchemaField(name, data_type, nullable or _is_none(default))
    return _declared(field, default)


def returned_keys(function: ast.FunctionDef | ast.AsyncFunctionDef) -> Fields:
    """The keys of the dicts a function returns - one, a list of them, ``jsonify(...)``, ``JsonResponse(...)`` -, but
    for mere answers."""
    names: dict[str, None] = {}
    for node in ast.walk(function):
        if isinstance(node, ast.Return) and node.value is not None:
            names.update(dict.fromkeys(_keys(node.value)))
    return tuple(SchemaField(n) for n in names) if names.keys() - _ACKNOWLEDGEMENTS else ()


def _keys(node: ast.expr) -> Iterator[str]:
    if isinstance(node, ast.Dict):
        yield from (k.value for k in node.keys if isinstance(k, ast.Constant) and isinstance(k.value, str))
    elif isinstance(node, ast.ListComp | ast.GeneratorExp):
        yield from _keys(node.elt)
    elif (isinstance(node, ast.List) and node.elts) or (isinstance(node, ast.Tuple) and node.elts):
        yield from _keys(node.elts[0])
    elif isinstance(node, ast.Call) and _last(node.func) in ("jsonify", "JSONResponse", "dict"):
        yield from (k.arg for k in node.keywords if k.arg and k.arg != "status_code")
        for argument in node.args[:1]:
            yield from _keys(argument)
    elif isinstance(node, ast.Call) and _last(node.func) in ("JsonResponse", "Response") and node.args:
        yield from _keys(node.args[0])  # Django's and Django REST framework's: the data, then options


def _model_fields(model: PayloadModel, find: Find, depth: int = 0) -> Fields:
    fields = _all_fields(model, find, depth)
    carried = [(f, owner) for f, owner in fields if f.many and f.item]
    if len(carried) == 1 and all(f.field.name in _COUNTERS for f, _ in fields if f is not carried[0][0]):
        item = find(carried[0][0].item, carried[0][1])
        if item is not None and depth < _MAX_BASES:
            return _model_fields(item, find, depth + 1)
    return unique_fields(f.field for f, _ in fields)


def _all_fields(model: PayloadModel, find: Find, depth: int) -> list[tuple[PayloadField, str]]:
    """The fields of a model, its bases' first, each with the module that declares it."""
    found: dict[str, tuple[PayloadField, str]] = {}
    for name in model.bases if depth < _MAX_BASES else ():
        base = find(name, model.module)
        if base is not None and base.name != model.name:
            found.update((f.field.name, (f, owner)) for f, owner in _all_fields(base, find, depth + 1))
    found.update((f.field.name, (f, model.module)) for f in model.fields)
    return list(found.values())


def _field(node: ast.AnnAssign, aliases: Mapping[str, str]) -> PayloadField:
    assert isinstance(node.target, ast.Name)
    inner, _ = _inner(node.annotation)
    many = isinstance(inner, ast.Subscript) and _last(inner.value) in _COLLECTIONS
    if isinstance(inner, ast.Subscript) and many:
        elements = inner.slice.elts if isinstance(inner.slice, ast.Tuple) else [inner.slice]
        inner = _inner(elements[0])[0] if elements else inner
    item = "" if _last(inner) in _TYPES else _named(inner, aliases)
    return PayloadField(annotated_field(node.target.id, node.annotation, node.value), item, many)


def _declared(field: SchemaField, default: ast.expr | None) -> SchemaField:
    """What ``Field(...)`` / ``Query(...)`` adds: a length, a description, the ``None`` it defaults to."""
    if not isinstance(default, ast.Call):
        return field
    keywords = {k.arg: k.value for k in default.keywords if k.arg}
    length, described = keywords.get("max_length"), keywords.get("description")
    if field.data_type == "string" and isinstance(length, ast.Constant) and isinstance(length.value, int):
        field = replace(field, data_type=f"varchar({length.value})")
    if isinstance(described, ast.Constant) and isinstance(described.value, str):
        field = replace(field, description=described.value)
    first = default.args[0] if default.args else keywords.get("default")
    return replace(field, nullable=field.nullable or _is_none(first))


def _type_of(annotation: ast.expr) -> tuple[str, bool]:
    node, nullable = _inner(annotation)
    if isinstance(node, ast.Subscript):
        kind = _last(node.value)
        return ("array" if kind in _COLLECTIONS else _TYPES.get(kind, kind)), nullable
    kind = _last(node)
    return ("array" if kind in _COLLECTIONS else _TYPES.get(kind, kind)), nullable


def _inner(node: ast.expr) -> tuple[ast.expr, bool]:
    """``node`` without ``Optional``, ``| None``, ``Annotated`` and quotes, and whether it may be ``None``."""
    nullable = False
    for _ in range(_MAX_BASES):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            try:
                node = ast.parse(node.value, mode="eval").body
            except (SyntaxError, ValueError):
                break
        parts: Iterable[ast.expr]
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            parts = (node.left, node.right)
        elif isinstance(node, ast.Subscript) and _last(node.value) in ("Optional", "Union"):
            nullable = nullable or _last(node.value) == "Optional"
            parts = node.slice.elts if isinstance(node.slice, ast.Tuple) else (node.slice,)
        elif isinstance(node, ast.Subscript) and _last(node.value) in ("Annotated", "Mapped", "Required", "Final"):
            parts = node.slice.elts[:1] if isinstance(node.slice, ast.Tuple) else (node.slice,)
        else:
            break
        parts = list(parts)
        nullable = nullable or any(_is_none(p) for p in parts)
        node = next((p for p in parts if not _is_none(p)), node)
    return node, nullable


def _is_none(node: ast.expr | None) -> bool:
    return isinstance(node, ast.Constant) and node.value is None


def _named(node: ast.expr, aliases: Mapping[str, str]) -> str:
    """A dotted name with the imports of its module resolved (``""``: no name)."""
    if isinstance(node, ast.Subscript):  # Response[User]
        node = node.value
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return aliases.get(node.value, node.value)
    dotted = _dotted(node)
    head, separator, rest = dotted.partition(".")
    return f"{aliases.get(head, head)}{separator}{rest}" if dotted else ""


def _dotted(node: ast.expr) -> str:
    if isinstance(node, ast.Attribute):
        owner = _dotted(node.value)
        return f"{owner}.{node.attr}" if owner else ""
    return node.id if isinstance(node, ast.Name) else ""


def _last(node: ast.expr) -> str:
    return _dotted(node).rpartition(".")[2]
