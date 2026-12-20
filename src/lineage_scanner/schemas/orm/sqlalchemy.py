"""Table schemas from SQLAlchemy: declarative classes, SQLModel classes and Core ``Table`` objects.

A model declares the columns of its table: ``Column(String(255), nullable=False)``, ``mapped_column()`` with
a ``Mapped[...]`` annotation, or a ``Column`` of ``Table("name", metadata, ...)``. Their types are written the
way SQLAlchemy names them in a database (``VARCHAR(255)``, ``INTEGER``, ``TIMESTAMP``), as introspection of the
database would; nullability follows SQLAlchemy's defaults (a column is nullable unless it is a primary key, and
a ``mapped_column`` takes it from ``Optional`` of its annotation); comments and ``doc`` describe them, and a
foreign key is named in the description.

A SQLModel class with ``table=True`` is a table named after the class (``HeroTeam``: ``heroteam``) unless it has a
``__tablename__``. Its columns are its annotated fields and those of the models it inherits from, with what
``Field(...)`` says of them; a ``Relationship`` is none.

Columns of mixins and abstract bases are inherited by the models that list them, from other modules too.
Python is read with :mod:`ast`, so nothing is imported or run.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from dataclasses import dataclass
from functools import cached_property
from typing import Final

from lineage_scanner.analysis.code.declarations import (
    Declarations,
    DeclaredClass,
    PythonModule,
    assigned,
    flag,
    keywords,
    last,
    string,
)
from lineage_scanner.analysis.code.modules import statements
from lineage_scanner.analysis.sql.catalog import RelationSchema
from lineage_scanner.domain.models import SchemaField
from lineage_scanner.schemas.orm.model import DeclaredModel, Framework, declared_relation

_TABLE_CALL: Final = re.compile(r"\bTable\s*\(")
_MODULES: Final = ("sqlalchemy", "flask_sqlalchemy", "sqlmodel")
_COLUMNS: Final = frozenset({"Column", "mapped_column"})
_NOT_TYPES: Final = frozenset(
    {"ForeignKey", "Sequence", "Identity", "Computed", "CheckConstraint", "FetchedValue", "DefaultClause"}
)
_GENERIC_TYPES: Final = {
    "Integer": "INTEGER", "BigInteger": "BIGINT", "SmallInteger": "SMALLINT", "String": "VARCHAR",
    "Unicode": "VARCHAR", "Text": "TEXT", "UnicodeText": "TEXT", "Boolean": "BOOLEAN", "Date": "DATE",
    "DateTime": "TIMESTAMP", "Time": "TIME", "Interval": "INTERVAL", "Float": "FLOAT", "Double": "DOUBLE",
    "Numeric": "NUMERIC", "LargeBinary": "BLOB", "PickleType": "BLOB", "Uuid": "UUID", "Enum": "ENUM",
}  # fmt: skip
"""SQLAlchemy's generic types, by the name a database gives them."""
_ANNOTATED_TYPES: Final = {
    "int": "INTEGER", "str": "VARCHAR", "bool": "BOOLEAN", "float": "FLOAT", "Decimal": "NUMERIC",
    "datetime": "TIMESTAMP", "date": "DATE", "time": "TIME", "timedelta": "INTERVAL", "UUID": "UUID",
    "bytes": "BLOB",
}  # fmt: skip
"""The types SQLAlchemy maps ``Mapped[...]`` annotations to (its default ``type_annotation_map``)."""
_TEXTS: Final = frozenset({"EmailStr", "AnyUrl", "HttpUrl", "SecretStr", "Path", "IPv4Address", "IPv6Address"})
"""What SQLModel also keeps as text."""
_SIZES: Final = ("length", "precision", "scale")


def sqlalchemy_models(classes: Declarations[DeclaredClass]) -> Iterator[DeclaredModel]:
    """The classes that are tables: those with a ``__tablename__``, and SQLModel's with ``table=True``."""
    modules: dict[str, _Module] = {}
    for declared in classes.values():
        own = modules.get(declared.module.name)
        if own is None:
            own = modules[declared.module.name] = _Module(declared.module, classes)
        table = _table_of(declared.node)
        if table:
            columns: dict[str, SchemaField] = {}
            for attribute, field in own.attributes(declared, modules):
                columns.setdefault(attribute, field)
            table = _qualified(table, _schema_of(declared.node))
            yield DeclaredModel(declared.name, table, Framework.SQLALCHEMY, columns, source=declared.module.path)


def core_tables(module: PythonModule) -> Iterator[RelationSchema]:
    """The ``Table(...)`` objects of a module."""
    if _TABLE_CALL.search(module.source) is None:  # not NetBoxTable(...): django-tables2 names its classes so
        return
    names = _Names.of(module.tree)
    for node in ast.walk(module.tree):
        if isinstance(node, ast.Call) and names.resolve(node.func) == "Table":
            relation = _core_table(node, names, module.path)
            if relation is not None:
                yield relation


@dataclass(frozen=True, slots=True)
class _Names:
    """What the names of a module stand for: ``SAColumn`` is ``Column`` after ``import Column as SAColumn``."""

    aliases: dict[str, str]
    star: bool
    """``from sqlalchemy import *``: any free name may be SQLAlchemy's."""
    local: frozenset[str]

    @classmethod
    def of(cls, tree: ast.Module) -> _Names:
        aliases: dict[str, str] = {}
        star = False
        for node in statements(tree.body):
            if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] in _MODULES:
                for alias in node.names:
                    star = star or alias.name == "*"
                    aliases[alias.asname or alias.name] = alias.name
        local = frozenset(n.name for n in statements(tree.body) if isinstance(n, ast.ClassDef | ast.FunctionDef))
        return cls(aliases, star, local)

    def resolve(self, node: ast.expr) -> str:
        """The SQLAlchemy name a callee stands for (``""``: none): ``sa.Column``, ``db.Column``, ``SAColumn``."""
        if isinstance(node, ast.Attribute):
            return node.attr
        if isinstance(node, ast.Name):
            if node.id in self.aliases:
                return self.aliases[node.id]
            return node.id if self.star and node.id not in self.local else ""
        return ""


class _Module:
    """A module with models: what its names stand for, as far as columns are concerned."""

    def __init__(self, module: PythonModule, classes: Declarations[DeclaredClass]) -> None:
        self._module = module
        self._classes = classes
        self._enums: dict[str, bool] = {}

    @cached_property
    def names(self) -> _Names:
        return _Names.of(self._module.tree)

    def is_enum(self, name: str) -> bool:
        """``name`` is an enumeration of the code base."""
        if name not in self._enums:
            found = self._classes.find(self._module.aliases.get(name, name), self._module.name)
            self._enums[name] = found is not None and any(last(b).endswith("Enum") for b in found.node.bases)
        return self._enums[name]

    def attributes(self, declared: DeclaredClass, modules: dict[str, _Module]) -> Iterator[tuple[str, SchemaField]]:
        """The columns of a model by the attribute that holds them, its own before the inherited ones."""
        return self._attributes(declared, modules, set(), annotated=_is_table(declared.node))

    def _attributes(
        self, declared: DeclaredClass, modules: dict[str, _Module], seen: set[str], *, annotated: bool
    ) -> Iterator[tuple[str, SchemaField]]:
        seen.add(declared.name)
        for statement in declared.node.body:
            found = _annotated_field(statement, self) if annotated else _attribute_field(statement, self)
            if found is not None:
                yield found
        for name in declared.bases:
            parent = self._classes.find(name, self._module.name)
            if parent is None or parent.name in seen or (_table_of(parent.node) and not annotated):
                continue
            owner = modules.setdefault(parent.module.name, _Module(parent.module, self._classes))
            yield from owner._attributes(parent, modules, seen, annotated=annotated)


def _attribute_field(statement: ast.stmt, module: _Module) -> tuple[str, SchemaField] | None:
    """``name = Column(...)``, ``name: Mapped[int] = mapped_column(...)``, or a bare ``name: Mapped[int]``."""
    annotation: ast.expr | None = None
    value: ast.expr | None
    if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
        target, value = statement.targets[0], statement.value
    elif isinstance(statement, ast.AnnAssign):
        target, annotation, value = statement.target, statement.annotation, statement.value
    else:
        return None
    if not isinstance(target, ast.Name) or target.id.startswith("__"):
        return None
    mapped = _mapped(annotation)
    if isinstance(value, ast.Call):
        callee = module.names.resolve(value.func)
        if callee not in _COLUMNS:
            return None
        return target.id, _column(value, target.id, mapped if callee == "mapped_column" else None, module)
    if value is None and mapped is not None:  # a bare annotation is a column of the annotated type
        data_type, optional = _annotated(mapped, module)
        return (target.id, SchemaField(target.id, data_type, optional)) if data_type else None
    return None


def _annotated_field(statement: ast.stmt, module: _Module) -> tuple[str, SchemaField] | None:
    """A field of a SQLModel class: ``name: str | None = Field(default=None, max_length=32)``."""
    if not isinstance(statement, ast.AnnAssign) or not isinstance(statement.target, ast.Name):
        return None
    name, value = statement.target.id, statement.value
    annotation, metadata = _unwrapped(_parsed(statement.annotation))
    if name.startswith("_") or name == "model_config" or last(_callee(annotation)) == "ClassVar":
        return None
    if isinstance(annotation, ast.Subscript) and last(annotation.value) == "ClassVar":
        return None
    given: dict[str, ast.expr] = {}
    for call in (*metadata, value):
        if isinstance(call, ast.Call):
            if last(call.func) == "Relationship":
                return None
            given.update(keywords(call))
    column = given.get("sa_column")
    if isinstance(column, ast.Call):
        return name, _column(column, name, None, module)
    data_type, optional = _annotated(annotation, module)
    if "sa_type" in given:
        data_type = _sql_type(given["sa_type"], module)
    elif isinstance(annotation, ast.Subscript) and not data_type:  # list["Hero"]: no column SQLModel could make
        return None
    data_type = _sized(data_type, given)
    primary_key = flag(given.get("primary_key")) is True
    nullable = flag(given.get("nullable"))
    if nullable is None:
        nullable = not primary_key and optional
    extra = _literal_dict(given.get("sa_column_kwargs"))
    references = string(given.get("foreign_key"))
    described = extra.get("comment") or string(given.get("description")) or _references(references)
    return name, SchemaField(extra.get("name") or name, data_type, nullable, primary_key, described, references)


def _sized(data_type: str, given: dict[str, ast.expr]) -> str:
    """The type with the length or the precision ``Field(...)`` gives."""
    sizes = {"VARCHAR": ("max_length",), "NUMERIC": ("max_digits", "decimal_places")}.get(data_type, ())
    arguments = [str(a.value) for s in sizes if isinstance(a := given.get(s), ast.Constant) and a.value is not None]
    return f"{data_type}({', '.join(arguments)})" if arguments else data_type


def _literal_dict(node: ast.expr | None) -> dict[str, str]:
    if not isinstance(node, ast.Dict):
        return {}
    return {string(k): string(v) for k, v in zip(node.keys, node.values, strict=True) if k is not None}


def _column(call: ast.Call, key: str, mapped: ast.expr | None, module: _Module | None) -> SchemaField:
    """A ``Column`` / ``mapped_column`` call: its name, type, nullability, key and description."""
    name = key
    data_type = ""
    references = ""
    for index, argument in enumerate(call.args):
        if index == 0 and isinstance(argument, ast.Constant) and isinstance(argument.value, str):
            name = argument.value
        elif isinstance(argument, ast.Call) and last(argument.func) == "ForeignKey":
            references = string(argument.args[0]) if argument.args else ""
        elif not data_type and last(_callee(argument)) not in _NOT_TYPES:
            data_type = _sql_type(argument, module)
    given = keywords(call)
    name = string(given.get("name")) or name
    if "type_" in given:
        data_type = _sql_type(given["type_"], module)
    primary_key = flag(given.get("primary_key")) is True
    nullable = flag(given.get("nullable"))
    annotated, optional = _annotated(mapped, module) if mapped is not None else ("", True)
    if nullable is None:
        nullable = not primary_key and optional
    description = string(given.get("comment")) or string(given.get("doc"))
    description = description or _references(references)
    return SchemaField(name, data_type or annotated, nullable, primary_key, description, references)


def _references(column: str) -> str:
    return f"References {column}." if column else ""


def _core_table(call: ast.Call, names: _Names, source: str) -> RelationSchema | None:
    """``Table("name", metadata, Column("id", Integer), ..., schema="s")``."""
    table = string(call.args[0]) if call.args else ""
    if not table:
        return None
    columns = (a for a in call.args[1:] if isinstance(a, ast.Call) and names.resolve(a.func) == "Column")
    fields = [field for column in columns if (field := _column(column, "", None, None)).name]
    schema = next((string(k.value) for k in call.keywords if k.arg == "schema"), "")
    return declared_relation(_qualified(table, schema), fields, source) if fields else None


def _sql_type(node: ast.expr, module: _Module | None) -> str:
    """A SQLAlchemy type as a database names it: ``String(255)`` is ``VARCHAR(255)``."""
    callee = _callee(node)
    name = last(callee)
    if not name:
        return ""
    sql = _GENERIC_TYPES.get(name, name)
    if not isinstance(node, ast.Call):
        return sql
    given = keywords(node)
    if name == "DateTime" and flag(given.get("timezone")) is True:
        return "TIMESTAMP WITH TIME ZONE"
    sizes = (*node.args, *(given[size] for size in _SIZES if size in given))
    arguments = [argument for argument in (_argument(a, module) for a in sizes) if argument]
    return f"{sql}({', '.join(arguments)})" if arguments else sql


def _argument(node: ast.expr, module: _Module | None) -> str:
    """A type argument: a length or precision, a value of an enumeration, the enumeration, an item type."""
    if isinstance(node, ast.Constant) and isinstance(node.value, int | str) and not isinstance(node.value, bool):
        return repr(node.value) if isinstance(node.value, str) else str(node.value)
    if isinstance(node, ast.Name | ast.Attribute):
        name = last(node)
        return name if name not in _GENERIC_TYPES or _is_enum(name, module) else _GENERIC_TYPES[name]
    if isinstance(node, ast.Call):
        return _sql_type(node, module)
    return ""


def _is_enum(name: str, module: _Module | None) -> bool:
    return module is not None and module.is_enum(name)


def _parsed(annotation: ast.expr) -> ast.expr:
    """An annotation, also one written as a string."""
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            return ast.parse(annotation.value, mode="eval").body
        except (SyntaxError, ValueError):
            return annotation
    return annotation


def _unwrapped(annotation: ast.expr) -> tuple[ast.expr, list[ast.expr]]:
    """``X`` and the metadata of ``Annotated[X, ...]``."""
    if not isinstance(annotation, ast.Subscript) or last(annotation.value) != "Annotated":
        return annotation, []
    parts = annotation.slice.elts if isinstance(annotation.slice, ast.Tuple) else [annotation.slice]
    return parts[0], parts[1:]


def _mapped(annotation: ast.expr | None) -> ast.expr | None:
    """``X`` of a ``Mapped[X]`` annotation."""
    annotation = _parsed(annotation) if annotation is not None else None
    if isinstance(annotation, ast.Subscript) and last(annotation.value) == "Mapped":
        return annotation.slice
    return None


def _annotated(node: ast.expr, module: _Module | None) -> tuple[str, bool]:
    """The type SQLAlchemy derives from an annotation, and whether it is optional."""
    optional = False
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):  # X | None
        members = [node.left, node.right]
    elif isinstance(node, ast.Subscript) and last(node.value) in ("Optional", "Union"):
        members = node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]
        optional = last(node.value) == "Optional"
    else:
        members = [node]
    optional = optional or any(isinstance(m, ast.Constant) and m.value is None for m in members)
    node = next((m for m in members if not (isinstance(m, ast.Constant) and m.value is None)), node)
    name = last(_unwrapped(node)[0])
    if name in _ANNOTATED_TYPES:
        return _ANNOTATED_TYPES[name], optional
    if name in _TEXTS:
        return "VARCHAR", optional
    return f"ENUM({name})" if name and _is_enum(name, module) else "", optional


def _is_table(node: ast.ClassDef) -> bool:
    """``class Hero(SQLModel, table=True)``"""
    return any(k.arg == "table" and flag(k.value) is True for k in node.keywords)


def _table_of(node: ast.ClassDef) -> str:
    """The table a class is (``""``: none)."""
    return string(assigned(node.body, "__tablename__")) or (node.name.lower() if _is_table(node) else "")


def _schema_of(node: ast.ClassDef) -> str:
    """The ``schema`` of ``__table_args__``: a dict, or the dict that ends a tuple."""
    value = assigned(node.body, "__table_args__")
    if isinstance(value, ast.Tuple) and value.elts:
        value = value.elts[-1]
    return _literal_dict(value).get("schema", "")


def _qualified(table: str, schema: str) -> str:
    return f"{schema}.{table}" if schema else table


def _callee(node: ast.expr) -> ast.expr:
    return node.func if isinstance(node, ast.Call) else node
