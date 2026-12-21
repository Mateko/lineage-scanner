"""Table schemas from the models of object-relational mappers: SQLAlchemy, SQLModel and Django.

A model inherits columns from classes of other modules, so :class:`OrmSchemaProvider` reads every module with models
before it answers for the first.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from typing import Final

from lineage_scanner.analysis.code.declarations import Declarations, DeclaredClass, PythonModule, class_declarations
from lineage_scanner.analysis.code.modules import ModuleIndex
from lineage_scanner.analysis.sql.analyzer import SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import RelationSchema
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.schemas.base import SchemaFacts, SchemaProvider
from lineage_scanner.schemas.orm.django import DJANGO_HINT, DjangoSettings, django_models, is_migration, with_builtins
from lineage_scanner.schemas.orm.model import DeclaredModel, Framework, Relation
from lineage_scanner.schemas.orm.sqlalchemy import core_tables, sqlalchemy_models

__all__ = [
    "DJANGO_HINT", "DeclaredModel", "DjangoSettings", "Framework", "OrmSchemaProvider", "Relation", "orm_models",
    "orm_modules", "orm_relations",
]  # fmt: skip

_HINT: Final = re.compile(
    r"(?:Column|mapped_column|Table)\s*\(|Mapped\["  # also an alias: SAColumn(
    r"|sqlmodel\b|table\s*=\s*True\b|" + DJANGO_HINT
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


def orm_modules(sources: Iterable[tuple[str, str]]) -> list[PythonModule]:
    """The modules of ``sources`` (path, content) that may declare models, and those of Django they may use."""
    parsed = (PythonModule.parse(path, source) for path, source in sources if not is_migration(path, source))
    return with_builtins(module for module in parsed if module is not None)


def orm_models(
    modules: Sequence[PythonModule],
    index: ModuleIndex | None = None,
    classes: Declarations[DeclaredClass] | None = None,
) -> Iterator[DeclaredModel]:
    """The classes of ``modules`` that are tables, and the tables of their many-to-many relations."""
    classes = classes or class_declarations(modules, index)
    yield from sqlalchemy_models(classes)
    yield from django_models(classes, DjangoSettings.of(modules))


def orm_relations(sources: Iterable[tuple[str, str]]) -> dict[str, list[RelationSchema]]:
    """The tables Python modules (path, content) declare, by path."""
    modules = orm_modules(sources)
    found: dict[str, list[RelationSchema]] = defaultdict(list)
    for model in orm_models(modules):
        if model.declares and model.source:
            found[model.source].append(model.relation(model.source))
    for module in modules:
        found[module.path].extend(core_tables(module))
    return dict(found)


def _contents(files: Iterable[SourceFile]) -> Iterator[tuple[str, str]]:
    for file in files:
        try:
            yield file.relative_path, file.read_text()
        except OSError:  # reported by the collector, which reads the file too
            continue
