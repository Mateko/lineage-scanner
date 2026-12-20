"""What a model class of an object-relational mapper declares, whichever framework it is written for."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum

from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaOrigin
from lineage_scanner.domain.models import SchemaField


class Framework(StrEnum):
    """Whose queries a model is used by."""

    SQLALCHEMY = "sqlalchemy"
    """SQLAlchemy and what is built on it: Flask-SQLAlchemy, SQLModel."""
    DJANGO = "django"


@dataclass(frozen=True, slots=True)
class Relation:
    """Rows of another model a model reaches by an attribute (``order.buyer``, ``check.ping_set``)."""

    attribute: str
    """The attribute rows have (``ping_set``; ``""``: none, as for ``related_name="+"``)."""
    lookup: str
    """The name queries follow it by (``ping`` in ``Check.objects.filter(ping__kind="fail")``)."""
    target: str
    """Qualified name of the model reached."""
    column: str = ""
    """The column that refers to the other rows: of this model's table for a foreign key, of the target's for the
    rows that refer to these (``""``: a many-to-many relation, through ``through``)."""
    many: bool = False
    through: str = ""
    """The model of the table that joins the two (a many-to-many relation)."""
    own: bool = False
    """The column is this model's (a foreign key), not the target's."""


@dataclass(frozen=True, slots=True)
class DeclaredModel:
    name: str
    """Qualified name of the class."""
    table: str
    framework: Framework
    columns: Mapping[str, SchemaField] = field(default_factory=dict)
    """The columns of the table by the attribute queries name them by."""
    relations: tuple[Relation, ...] = ()
    managers: tuple[str, ...] = ()
    """The attributes of the class that start a query (Django's ``objects``)."""
    parents: tuple[str, ...] = ()
    """Models whose tables hold some of its columns (Django's multi-table inheritance)."""
    declares: bool = True
    """It is where its table is declared (a proxy shares its parent's)."""
    source: str = ""
    """The file that declares it."""

    def relation(self, source: str) -> RelationSchema:
        """The table, as declared in the file ``source``."""
        unique: dict[str, SchemaField] = {}
        for column in self.columns.values():  # a model's own column overrides the one of a mixin
            unique.setdefault(column.name.lower(), column)
        return declared_relation(self.table, unique.values(), source)


def declared_relation(name: str, fields: Iterable[SchemaField], source: str) -> RelationSchema:
    declared = tuple(fields)
    return RelationSchema(name, tuple(f.name for f in declared), SchemaOrigin.DECLARED, source, declared)
