"""SQL scripts, including dbt models (``ref()`` / ``source()`` / ``config()``)."""

from __future__ import annotations

from lineage_scanner.analysis.sql.dbt import as_dbt_model
from lineage_scanner.analysis.sql.mapper import SqlContext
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
        sql, detector, attributes = content, "sql.file", {}
        model = as_dbt_model(file.relative_path, content, self.context.sql.analyzer)
        if model is not None:
            sql, detector = model.sql, "dbt.model"
            attributes = {"dbt_model": model.name, "materialized": model.materialized}
        context = SqlContext(job=self.job(file), path=file.relative_path, detector=detector, attributes=attributes)
        findings = self.context.sql.map_sql(sql, context)
        result.accesses.extend(findings.accesses)
        result.flows.extend(findings.flows)
        result.diagnostics.extend(findings.diagnostics)
        return result.deduplicated()
