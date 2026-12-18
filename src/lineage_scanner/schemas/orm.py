"""Table schemas from ORM models: SQLAlchemy declarative classes and Core ``Table`` objects.

A model declares the columns of its table: ``Column(String(255), nullable=False)``, ``mapped_column()`` with
a ``Mapped[...]`` annotation, or a ``Column`` of ``Table("name", metadata, ...)``. Their types are written the
way SQLAlchemy names them in a database (``VARCHAR(255)``, ``INTEGER``, ``TIMESTAMP``), as introspection of the
database would; nullability follows SQLAlchemy's defaults (a column is nullable unless it is a primary key, and
a ``mapped_column`` takes it from ``Optional`` of its annotation); comments and ``doc`` describe them, and a
foreign key is named in the description.

Columns of mixins and abstract bases of the same module are inherited by the models that list them.
Python is read with :mod:`ast`, so nothing is imported or run.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Final

from lineage_scanner.analysis.sql.analyzer import SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaOrigin
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import SchemaField
from lineage_scanner.schemas.base import SchemaFacts, SchemaProvider

_HINT: Final = re.compile(r"(?:Column|mapped_column|Table)\s*\(|\bMapped\[")  # also an alias: SAColumn(
_MODULES: Final = ("sqlalchemy", "flask_sqlalchemy")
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
_SIZES: Final = ("length", "precision", "scale")


class OrmSchemaProvider(SchemaProvider):
    """Columns of SQLAlchemy models and ``Table`` objects in Python modules."""

    name = "orm"
    hint = _HINT

    def __init__(self, analyzer: SqlAnalyzer | None = None) -> None:
        del analyzer  # the factory signature of every provider

    def supports(self, file: SourceFile) -> bool:
        return file.language is Language.PYTHON

    def collect(self, file: SourceFile, content: str) -> SchemaFacts:
        if not _HINT.search(content):
            return SchemaFacts()
        try:
            tree = ast.parse(content)
        except (SyntaxError, ValueError):
            return SchemaFacts()
        return SchemaFacts(relations=list(sqlalchemy_relations(tree, file.relative_path)))


def sqlalchemy_relations(tree: ast.Module, source: str) -> Iterator[RelationSchema]:
    """The tables a module declares: models with a ``__tablename__``, and ``Table(...)`` calls."""
    names = _Names.of(tree)
    classes = {node.name: node for node in tree.body if isinstance(node, ast.ClassDef)}
    enums = {name for name, node in classes.items() if any(_last(b).endswith("Enum") for b in node.bases)}
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            table = _class_string(node, "__tablename__")
            if table:
                fields = _unique(_model_fields(node, classes, enums, names, set()))
                yield _relation(_qualified(table, _schema_of(node)), fields, source)
        elif isinstance(node, ast.Call) and names.resolve(node.func) == "Table":
            relation = _core_table(node, names, source)
            if relation is not None:
                yield relation


def sqlalchemy_models(tree: ast.Module) -> Iterator[tuple[str, str, dict[str, SchemaField]]]:
    """The models of a module: class, table, and its columns by the attribute queries name them by."""
    names = _Names.of(tree)
    classes = {node.name: node for node in tree.body if isinstance(node, ast.ClassDef)}
    for node in classes.values():
        table = _class_string(node, "__tablename__")
        if table:
            columns: dict[str, SchemaField] = {}
            for attribute, field in _model_attributes(node, classes, set(), names, set()):
                columns.setdefault(attribute, field)
            yield node.name, _qualified(table, _schema_of(node)), columns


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
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] in _MODULES:
                for alias in node.names:
                    star = star or alias.name == "*"
                    aliases[alias.asname or alias.name] = alias.name
        local = frozenset(n.name for n in ast.walk(tree) if isinstance(n, ast.ClassDef | ast.FunctionDef))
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


def _model_fields(
    node: ast.ClassDef, classes: dict[str, ast.ClassDef], enums: set[str], names: _Names, seen: set[str]
) -> Iterator[SchemaField]:
    """The columns of a model class, then those of the mixins and abstract bases it inherits them from."""
    for _, field in _model_attributes(node, classes, enums, names, seen):
        yield field


def _model_attributes(
    node: ast.ClassDef, classes: dict[str, ast.ClassDef], enums: set[str], names: _Names, seen: set[str]
) -> Iterator[tuple[str, SchemaField]]:
    """The columns of a model by the attribute that holds them, its own before the inherited ones."""
    seen.add(node.name)
    for statement in node.body:
        field = _attribute_field(statement, enums, names)
        if field is not None:
            yield _target(statement), field
    for base in node.bases:
        parent = classes.get(_last(base))
        if parent is not None and parent.name not in seen and not _class_string(parent, "__tablename__"):
            yield from _model_attributes(parent, classes, enums, names, seen)


def _target(statement: ast.stmt) -> str:
    """The name a class-level assignment binds."""
    target = statement.targets[0] if isinstance(statement, ast.Assign) else getattr(statement, "target", None)
    return target.id if isinstance(target, ast.Name) else ""


def _attribute_field(statement: ast.stmt, enums: set[str], names: _Names) -> SchemaField | None:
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
        callee = names.resolve(value.func)
        if callee not in _COLUMNS:
            return None
        return _column(value, target.id, mapped if callee == "mapped_column" else None, enums, names)
    if value is None and mapped is not None:  # a bare annotation is a column of the annotated type
        data_type, optional = _annotated(mapped, enums)
        return SchemaField(target.id, data_type, optional) if data_type else None
    return None


def _column(call: ast.Call, key: str, mapped: ast.expr | None, enums: set[str], names: _Names) -> SchemaField | None:
    """A ``Column`` / ``mapped_column`` call: its name, type, nullability, key and description."""
    name = key
    data_type = ""
    references = ""
    for index, argument in enumerate(call.args):
        if index == 0 and isinstance(argument, ast.Constant) and isinstance(argument.value, str):
            name = argument.value
        elif isinstance(argument, ast.Call) and _last(argument.func) == "ForeignKey":
            references = _string(argument.args[0]) if argument.args else ""
        elif not data_type and _last(_callee(argument)) not in _NOT_TYPES:
            data_type = _sql_type(argument, enums)
    keywords = {k.arg: k.value for k in call.keywords if k.arg}
    name = _string(keywords.get("name")) or name
    if "type_" in keywords:
        data_type = _sql_type(keywords["type_"], enums)
    primary_key = _flag(keywords.get("primary_key")) is True
    nullable = _flag(keywords.get("nullable"))
    annotated, optional = _annotated(mapped, enums) if mapped is not None else ("", True)
    if nullable is None:
        nullable = not primary_key and optional
    description = _string(keywords.get("comment")) or _string(keywords.get("doc"))
    if references and not description:
        description = f"References {references}."
    return SchemaField(name, data_type or annotated, nullable, primary_key, description, references)


def _core_table(call: ast.Call, names: _Names, source: str) -> RelationSchema | None:
    """``Table("name", metadata, Column("id", Integer), ..., schema="s")``."""
    table = _string(call.args[0]) if call.args else ""
    if not table:
        return None
    columns = (a for a in call.args[1:] if isinstance(a, ast.Call) and names.resolve(a.func) == "Column")
    fields = [field for column in columns if (field := _column(column, "", None, set(), names)) and field.name]
    schema = next((_string(k.value) for k in call.keywords if k.arg == "schema"), "")
    return _relation(_qualified(table, schema), fields, source) if fields else None


def _relation(name: str, fields: Iterable[SchemaField], source: str) -> RelationSchema:
    declared = tuple(fields)
    return RelationSchema(name, tuple(f.name for f in declared), SchemaOrigin.DECLARED, source, declared)


def _sql_type(node: ast.expr, enums: set[str]) -> str:
    """A SQLAlchemy type as a database names it: ``String(255)`` is ``VARCHAR(255)``."""
    callee = _callee(node)
    name = _last(callee)
    if not name:
        return ""
    sql = _GENERIC_TYPES.get(name, name)
    if not isinstance(node, ast.Call):
        return sql
    keywords = {k.arg: k.value for k in node.keywords if k.arg}
    if name == "DateTime" and _flag(keywords.get("timezone")) is True:
        return "TIMESTAMP WITH TIME ZONE"
    given = (*node.args, *(keywords[size] for size in _SIZES if size in keywords))
    arguments = [argument for argument in (_argument(a, enums) for a in given) if argument]
    return f"{sql}({', '.join(arguments)})" if arguments else sql


def _argument(node: ast.expr, enums: set[str]) -> str:
    """A type argument: a length or precision, a value of an enumeration, the enumeration, an item type."""
    if isinstance(node, ast.Constant) and isinstance(node.value, int | str) and not isinstance(node.value, bool):
        return repr(node.value) if isinstance(node.value, str) else str(node.value)
    if isinstance(node, ast.Name | ast.Attribute):
        name = _last(node)
        return name if name in enums or name not in _GENERIC_TYPES else _GENERIC_TYPES[name]
    if isinstance(node, ast.Call):
        return _sql_type(node, enums)
    return ""


def _mapped(annotation: ast.expr | None) -> ast.expr | None:
    """``X`` of a ``Mapped[X]`` annotation (also written as a string)."""
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            annotation = ast.parse(annotation.value, mode="eval").body
        except SyntaxError:
            return None
    if isinstance(annotation, ast.Subscript) and _last(annotation.value) == "Mapped":
        return annotation.slice
    return None


def _annotated(node: ast.expr, enums: set[str]) -> tuple[str, bool]:
    """The type SQLAlchemy derives from ``Mapped[X]``, and whether ``X`` is optional."""
    optional = False
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):  # X | None
        parts = [node.left, node.right]
        optional = any(isinstance(p, ast.Constant) and p.value is None for p in parts)
        node = next((p for p in parts if not (isinstance(p, ast.Constant) and p.value is None)), node)
    elif isinstance(node, ast.Subscript) and _last(node.value) in ("Optional", "Union"):
        members = node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]
        optional = _last(node.value) == "Optional" or any(
            isinstance(m, ast.Constant) and m.value is None for m in members
        )
        node = next((m for m in members if not (isinstance(m, ast.Constant) and m.value is None)), node)
    name = _last(node)
    if name in enums:
        return f"ENUM({name})", optional
    return _ANNOTATED_TYPES.get(name, ""), optional


def _class_string(node: ast.ClassDef, attribute: str) -> str:
    """The string a class assigns to ``attribute`` in its body (``""``: none)."""
    for statement in node.body:
        targets = statement.targets if isinstance(statement, ast.Assign) else []
        if isinstance(statement, ast.AnnAssign):
            targets = [statement.target]
        value = statement.value if isinstance(statement, ast.Assign | ast.AnnAssign) else None
        if any(isinstance(t, ast.Name) and t.id == attribute for t in targets) and value is not None:
            return _string(value)
    return ""


def _schema_of(node: ast.ClassDef) -> str:
    """The ``schema`` of ``__table_args__``: a dict, or the dict that ends a tuple."""
    for statement in node.body:
        if not isinstance(statement, ast.Assign):
            continue
        if not any(isinstance(t, ast.Name) and t.id == "__table_args__" for t in statement.targets):
            continue
        value = statement.value
        if isinstance(value, ast.Tuple) and value.elts:
            value = value.elts[-1]
        if isinstance(value, ast.Dict):
            for key, item in zip(value.keys, value.values, strict=True):
                if key is not None and _string(key) == "schema":
                    return _string(item)
    return ""


def _qualified(table: str, schema: str) -> str:
    return f"{schema}.{table}" if schema else table


def _unique(fields: Iterable[SchemaField]) -> list[SchemaField]:
    """The first field of every name (a model's own column overrides the one of a mixin)."""
    found: dict[str, SchemaField] = {}
    for field in fields:
        found.setdefault(field.name.lower(), field)
    return list(found.values())


def _callee(node: ast.expr) -> ast.expr:
    return node.func if isinstance(node, ast.Call) else node


def _last(node: ast.expr) -> str:
    """The last part of a dotted name (``sa.String`` is ``String``); ``""`` for anything else."""
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Constant) and isinstance(node.value, str):  # a forward reference
        return node.value
    return ""


def _string(node: ast.expr | None) -> str:
    return node.value.strip() if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""


def _flag(node: ast.expr | None) -> bool | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, bool) else None
