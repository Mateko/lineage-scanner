"""Schema providers: adapters that learn table schemas from files of a repository.

A provider answers ``supports(file)`` from the path alone (content is read
only for files some provider wants) and returns :class:`SchemaFacts`:
relations with known columns, plus *definitions* - CTAS / views / dbt models
whose columns depend on other relations and are resolved later, in dependency
order, by the :class:`~lineage_scanner.schemas.collector.SchemaCollector`.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, Final

import yaml

from lineage_scanner.analysis.sql.analyzer import SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaOrigin
from lineage_scanner.analysis.sql.dbt import dbt_model_definition
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.schemas.base import SchemaFacts, SchemaProvider, SchemaProviderFactory
from lineage_scanner.schemas.formats import (
    SchemaFormatError,
    csv_header_relation,
    dbt_artifact_relations,
    dbt_properties_relations,
    information_schema_relations,
    is_dbt_artifact,
    is_dbt_properties,
    mapping_relations,
)
from lineage_scanner.schemas.infrastructure import InfrastructureSchemaProvider
from lineage_scanner.schemas.openlineage import SUFFIXES as OPENLINEAGE_SUFFIXES
from lineage_scanner.schemas.openlineage import openlineage_relations
from lineage_scanner.schemas.orm import OrmSchemaProvider

_CREATE: Final = re.compile(r"\bcreate\b", re.IGNORECASE)
_PROPERTIES_HINT: Final = re.compile(r"^\s*(?:models|sources|seeds|snapshots)\s*:", re.MULTILINE)
_MAX_ARTIFACT_BYTES: Final = 256 * 1024 * 1024
_MAX_SEEDS: Final = 5000

__all__ = [
    "BUILTIN_SCHEMA_PROVIDERS", "DbtProjectProvider", "DbtPropertiesProvider", "InfrastructureSchemaProvider",
    "OrmSchemaProvider", "SchemaFacts", "SchemaProvider", "SchemaProviderFactory", "SqlSchemaProvider",
    "read_schema_file",
]  # fmt: skip


class SqlSchemaProvider(SchemaProvider):
    """``CREATE TABLE (...)`` column lists, CTAS / views and dbt models (resolved later)."""

    name = "sql"

    def __init__(self, analyzer: SqlAnalyzer) -> None:
        self._analyzer = analyzer

    def supports(self, file: SourceFile) -> bool:
        return file.language is Language.SQL

    def collect(self, file: SourceFile, content: str) -> SchemaFacts:
        model = dbt_model_definition(file.relative_path, content, self._analyzer)
        if model is not None:
            return SchemaFacts(definitions=[model])
        if not _CREATE.search(content):
            return SchemaFacts()
        facts = SchemaFacts()
        for definition in self._analyzer.definitions(content):
            if definition.columns:
                facts.relations.append(
                    RelationSchema(
                        definition.name,
                        definition.columns,
                        SchemaOrigin.DECLARED,
                        file.relative_path,
                        definition.fields,
                    )
                )
            elif definition.query is not None:
                facts.definitions.append(definition)
        return facts


class DbtPropertiesProvider(SchemaProvider):
    """dbt properties files (``schema.yml``): documented model, seed, snapshot and source columns."""

    name = "dbt-properties"

    def __init__(self, analyzer: SqlAnalyzer | None = None) -> None:
        del analyzer

    def supports(self, file: SourceFile) -> bool:
        return file.language is Language.YAML

    def collect(self, file: SourceFile, content: str) -> SchemaFacts:
        if "columns" not in content or not _PROPERTIES_HINT.search(content):
            return SchemaFacts()
        try:
            data = yaml.safe_load(content)
        except yaml.YAMLError:
            return SchemaFacts()
        if not is_dbt_properties(data):
            return SchemaFacts()
        return SchemaFacts(relations=dbt_properties_relations(data, file.relative_path))


class DbtProjectProvider(SchemaProvider):
    """A ``dbt_project.yml`` locates artifacts and seeds that file discovery skips.

    ``target/`` is git-ignored and excluded from scanning, yet ``target/catalog.json`` (``dbt docs generate``)
    holds the warehouse's real columns; seeds are CSV files whose header is the table schema.
    """

    name = "dbt-project"

    def __init__(self, analyzer: SqlAnalyzer | None = None) -> None:
        del analyzer

    def supports(self, file: SourceFile) -> bool:
        return file.path.name == "dbt_project.yml"

    def collect(self, file: SourceFile, content: str) -> SchemaFacts:
        project = _project(content)
        root = file.path.parent
        relations: list[RelationSchema] = []
        for path in self._artifacts(root, project):
            label = f"{file.relative_path}:{path.name}"
            relations.extend(read_schema_file(path, origin_label=label))
        for seed in self._seeds(root, project):
            with seed.open(encoding="utf-8", errors="replace") as handle:
                header = handle.readline()
            relation = csv_header_relation(
                seed.stem, header, f"{file.relative_path}:{seed.relative_to(root).as_posix()}"
            )
            if relation is not None:
                relations.append(relation)
        return SchemaFacts(relations=relations)

    def inputs(self, file: SourceFile) -> Iterator[Path]:
        try:
            project = _project(file.read_text())
        except OSError:
            return
        root = file.path.parent
        yield from self._artifacts(root, project)
        yield from self._seeds(root, project)

    @staticmethod
    def _artifacts(root: Path, project: Mapping[str, Any]) -> Iterator[Path]:
        target = root / str(project.get("target-path") or "target")
        for artifact in ("manifest.json", "catalog.json"):  # catalog last: it is the more trustworthy source
            path = target / artifact
            if path.is_file() and path.stat().st_size <= _MAX_ARTIFACT_BYTES:
                yield path

    @staticmethod
    def _seeds(root: Path, project: Mapping[str, Any]) -> Iterator[Path]:
        folders = project.get("seed-paths") or project.get("data-paths") or ["seeds", "data"]
        count = 0
        for folder in folders if isinstance(folders, list) else []:
            for seed in sorted((root / str(folder)).rglob("*.csv")):
                if count >= _MAX_SEEDS:
                    return
                count += 1
                yield seed


def _project(content: str) -> Mapping[str, Any]:
    try:
        project = yaml.safe_load(content) or {}
    except yaml.YAMLError:
        return {}
    return project if isinstance(project, Mapping) else {}


def read_schema_file(path: Path, *, origin_label: str | None = None) -> list[RelationSchema]:
    """Load an explicit schema file: dbt artifact, dbt properties, JSON/YAML mapping, information_schema CSV, DDL or
    OpenLineage events.

    Raises :class:`OSError` / :class:`SchemaFormatError` for unreadable or unsupported files.
    """
    label = origin_label or str(path)
    text = path.read_text(encoding="utf-8", errors="replace")
    suffix = path.suffix.lower()
    if suffix in {".csv", ".tsv"}:
        return information_schema_relations(text if suffix == ".csv" else text.replace("\t", ","), label)
    if suffix in OPENLINEAGE_SUFFIXES:
        return openlineage_relations(text, label)
    if suffix == ".sql":
        return [
            RelationSchema(d.name, d.columns, SchemaOrigin.DECLARED, label, d.fields)
            for d in SqlAnalyzer().definitions(text)
            if d.columns
        ]
    try:
        data = json.loads(text) if suffix == ".json" else yaml.safe_load(text)
    except (json.JSONDecodeError, yaml.YAMLError) as error:
        raise SchemaFormatError(f"cannot parse {path.name}: {error}") from error
    if is_dbt_artifact(data):
        return dbt_artifact_relations(data, label)
    if is_dbt_properties(data):
        return dbt_properties_relations(data, label)
    relations = [r for r in mapping_relations(data, label) if r.columns]
    if not relations:
        raise SchemaFormatError(f"no table schemas found in {path.name}")
    return relations


BUILTIN_SCHEMA_PROVIDERS: tuple[SchemaProviderFactory, ...] = (
    DbtProjectProvider,
    SqlSchemaProvider,
    DbtPropertiesProvider,
    InfrastructureSchemaProvider,
    OrmSchemaProvider,
)
