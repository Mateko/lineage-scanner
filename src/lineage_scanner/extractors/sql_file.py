"""SQL scripts, including dbt models (``ref()`` / ``source()`` / ``config()``)."""

from __future__ import annotations

from pathlib import PurePosixPath

from lineage_scanner.analysis.sql.mapper import SqlContext
from lineage_scanner.analysis.sql.templating import render_template
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import ExtractionResult
from lineage_scanner.extractors.base import Extractor


class SqlFileExtractor(Extractor):
    name = "sql"
    priority = 20

    def supports(self, file: SourceFile, head: str) -> bool:
        return file.language is Language.SQL

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        result = self.new_result(file)
        template = render_template(content)
        sql = content
        detector = "sql.file"
        attributes: dict[str, str] = {}
        if template.is_dbt or _in_dbt_models(file.relative_path):
            model = PurePosixPath(file.relative_path).stem
            analysis = self.context.sql.analyzer.analyze(content)
            statements = analysis.statements
            if statements and all(st.statement_type == "SELECT" for st in statements):
                # A dbt model is a SELECT materialised as a relation named after the file.
                sql = f"CREATE TABLE {model} AS {content}"
                detector = "dbt.model"
                attributes = {"dbt_model": model, "materialized": template.materialized or "view"}
        context = SqlContext(job=self.job(file), path=file.relative_path, detector=detector, attributes=attributes)
        findings = self.context.sql.map_sql(sql, context)
        result.accesses.extend(findings.accesses)
        result.flows.extend(findings.flows)
        result.diagnostics.extend(findings.diagnostics)
        return result.deduplicated()


def _in_dbt_models(path: str) -> bool:
    parts = PurePosixPath(path).parts
    return "models" in parts and any(p in {"dbt", "transform", "analytics"} for p in parts[: parts.index("models")])
