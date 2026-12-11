"""dbt conventions shared by SQL extraction and schema collection."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

from lineage_scanner.analysis.sql.templating import render_template

if TYPE_CHECKING:
    from lineage_scanner.analysis.sql.analyzer import RelationDefinition, SqlAnalyzer


@dataclass(frozen=True, slots=True)
class DbtModel:
    """A dbt model: a ``SELECT`` materialised as a relation named after its file."""

    name: str
    materialized: str
    sql: str
    """The model rewritten as ``CREATE TABLE <name> AS <select>`` so it can be analysed like any CTAS."""


def as_dbt_model(path: str, content: str, analyzer: SqlAnalyzer) -> DbtModel | None:
    """Recognise a dbt model (dbt templating or a ``models/`` folder of a dbt project) made of SELECTs only."""
    template = render_template(content)
    if not (template.is_dbt or in_dbt_models(path)) or not analyzer.is_query_only(content):
        return None
    name = model_name(path)
    return DbtModel(name, template.materialized or "view", f"CREATE TABLE {name} AS {content}")


def dbt_model_definition(path: str, content: str, analyzer: SqlAnalyzer) -> RelationDefinition | None:
    """The relation a dbt model defines (one parse; same recognition rules as :func:`as_dbt_model`)."""
    if not (render_template(content).is_dbt or in_dbt_models(path)):
        return None
    return analyzer.query_definition(model_name(path), content)


def model_name(path: str) -> str:
    return PurePosixPath(path).stem


def in_dbt_models(path: str) -> bool:
    parts = PurePosixPath(path).parts
    return "models" in parts and any(p in {"dbt", "transform", "analytics"} for p in parts[: parts.index("models")])
