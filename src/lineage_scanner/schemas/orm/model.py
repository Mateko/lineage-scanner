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


@dataclass(frozen=True, slots=True)
class DeclaredModel:
    name: str
    """Qualified name of the class."""
    table: str
    framework: Framework
    columns: Mapping[str, SchemaField] = field(default_factory=dict)
    """The columns of the table by the attribute queries name them by."""

    def relation(self, source: str) -> RelationSchema:
        """The table, as declared in the file ``source``."""
        unique: dict[str, SchemaField] = {}
        for column in self.columns.values():  # a model's own column overrides the one of a mixin
            unique.setdefault(column.name.lower(), column)
        return declared_relation(self.table, unique.values(), source)


def declared_relation(name: str, fields: Iterable[SchemaField], source: str) -> RelationSchema:
    declared = tuple(fields)
    return RelationSchema(name, tuple(f.name for f in declared), SchemaOrigin.DECLARED, source, declared)
