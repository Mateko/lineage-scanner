"""Table schemas from the models of object-relational mappers: SQLAlchemy and SQLModel.

A model inherits columns from classes of other modules, so :class:`OrmSchemaProvider` reads every module with models
before it answers for the first.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from typing import Final

from lineage_scanner.analysis.code.declarations import (
    Declarations,
    DeclaredClass,
    PythonModule,
    class_declarations,
)
from lineage_scanner.analysis.sql.analyzer import SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import RelationSchema
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.schemas.base import SchemaFacts, SchemaProvider
from lineage_scanner.schemas.orm.model import DeclaredModel, Framework
from lineage_scanner.schemas.orm.sqlalchemy import core_tables, sqlalchemy_models

__all__ = ["DeclaredModel", "Framework", "OrmSchemaProvider", "orm_models", "orm_relations"]

_HINT: Final = re.compile(
    r"(?:Column|mapped_column|Table)\s*\(|\bMapped\["  # also an alias: SAColumn(
    r"|\bsqlmodel\b|\btable\s*=\s*True\b"
)


class OrmSchemaProvider(SchemaProvider):
    """Columns of the models and ``Table`` objects in Python modules."""

    name = "orm"
    hint = _HINT

    def __init__(self, analyzer: SqlAnalyzer | None = None) -> None:
        del analyzer  # the factory signature of every provider
        self._files: Sequence[SourceFile] = ()
        self._relations: dict[str, list[RelationSchema]] | None = None

    def supports(self, file: SourceFile) -> bool:
        return file.language is Language.PYTHON

    def prepare(self, files: Sequence[SourceFile]) -> None:
        self._files, self._relations = files, None

    def collect(self, file: SourceFile, content: str) -> SchemaFacts:
        if self._relations is None:  # not in prepare: the key of a cached catalog needs the files, not their models
            self._relations = orm_relations(_contents(self._files))
        return SchemaFacts(relations=self._relations.get(file.relative_path, []))


def orm_models(classes: Declarations[DeclaredClass]) -> Iterator[DeclaredModel]:
    """The classes that are tables."""
    yield from sqlalchemy_models(classes)


def orm_relations(sources: Iterable[tuple[str, str]]) -> dict[str, list[RelationSchema]]:
    """The tables Python modules (path, content) declare, by path."""
    modules = [module for path, source in sources if (module := PythonModule.parse(path, source)) is not None]
    classes = class_declarations(modules)
    found: dict[str, list[RelationSchema]] = defaultdict(list)
    for model in orm_models(classes):
        path = classes[model.name].module.path
        found[path].append(model.relation(path))
    for module in modules:
        found[module.path].extend(core_tables(module))
    return dict(found)


def _contents(files: Iterable[SourceFile]) -> Iterator[tuple[str, str]]:
    for file in files:
        try:
            yield file.relative_path, file.read_text()
        except OSError:  # reported by the collector, which reads the file too
            continue
