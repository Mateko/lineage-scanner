"""Jupyter notebooks: code cells, ``%%sql`` / ``%sql`` magics and shell escapes."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, replace
from typing import Any, Final

from lineage_scanner.analysis.sql.mapper import SqlContext
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import Diagnostic, ExtractionResult, Severity, SourceLocation, freeze_attributes
from lineage_scanner.extractors.base import Extractor
from lineage_scanner.extractors.code import FrontendFactory

_SQL_CELL: Final = re.compile(r"^\s*%%(?:sql|sparksql|bigquery|snowflake|kql)\b[^\n]*\n", re.IGNORECASE)
_SQL_LINE: Final = re.compile(r"^(\s*)%sql\s+(?P<sql>.+)$", re.IGNORECASE)
_MAGIC_OR_SHELL: Final = re.compile(r"^(\s*)[%!]")
_KERNEL_LANGUAGES: Final[dict[str, Language]] = {
    "python": Language.PYTHON, "r": Language.R, "julia": Language.JULIA, "scala": Language.SCALA,
    "sql": Language.SQL, "javascript": Language.JAVASCRIPT, "typescript": Language.TYPESCRIPT,
    "java": Language.JAVA, "kotlin": Language.KOTLIN, "c#": Language.CSHARP, "go": Language.GO,
}  # fmt: skip


@dataclass(frozen=True, slots=True)
class _Cell:
    index: int
    first_line: int
    source: str


class NotebookExtractor(Extractor):
    name = "notebook"
    priority = 20

    def supports(self, file: SourceFile, head: str) -> bool:
        return file.language is Language.NOTEBOOK

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        result = self.new_result(file)
        try:
            notebook: dict[str, Any] = json.loads(content)
        except json.JSONDecodeError as error:
            result.diagnostics.append(
                Diagnostic(SourceLocation(file.relative_path), f"invalid notebook: {error}", Severity.WARNING)
            )
            return result
        language = _kernel_language(notebook)
        script_lines: list[str] = []
        cells: list[_Cell] = []
        for index, cell in enumerate(notebook.get("cells", []), start=1):
            if cell.get("cell_type") != "code":
                continue
            source = _cell_source(cell)
            cells.append(_Cell(index, len(script_lines) + 1, source))
            if _SQL_CELL.match(source) or language is Language.SQL:
                self._sql(file, _SQL_CELL.sub("", source, count=1), len(script_lines) + 1, index, result)
                script_lines.extend("" for _ in source.splitlines())
                continue
            for line in source.splitlines():
                script_lines.append(self._line(file, line, len(script_lines) + 1, index, result))
        if language is not Language.SQL:
            factory = FrontendFactory(self.context.config.parser_backend)
            model, _ = factory.parse("\n".join(script_lines), file.relative_path, language)
            model.language = language.value
            analysed = self.context.code.analyze(model, self.job(file), file.relative_path)
            result.extend(_with_cells(analysed, cells))
        return result.deduplicated()

    def _line(self, file: SourceFile, line: str, number: int, cell: int, result: ExtractionResult) -> str:
        inline = _SQL_LINE.match(line)
        if inline:
            self._sql(file, inline.group("sql"), number, cell, result)
            return ""
        if _MAGIC_OR_SHELL.match(line):
            return ""
        return line

    def _sql(self, file: SourceFile, sql: str, line: int, cell: int, result: ExtractionResult) -> None:
        context = SqlContext(
            job=self.job(file),
            path=file.relative_path,
            line=line,
            detector="notebook.sql_magic",
            attributes={"cell": str(cell)},
        )
        findings = self.context.sql.map_sql(sql, context)
        result.accesses.extend(findings.accesses)
        result.flows.extend(findings.flows)


def _kernel_language(notebook: dict[str, Any]) -> Language:
    metadata = notebook.get("metadata", {})
    name = str(metadata.get("kernelspec", {}).get("language") or metadata.get("language_info", {}).get("name") or "")
    return _KERNEL_LANGUAGES.get(name.lower(), Language.PYTHON)


def _cell_source(cell: dict[str, Any]) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def _with_cells(result: ExtractionResult, cells: list[_Cell]) -> ExtractionResult:
    """Annotate accesses with the notebook cell they come from."""

    def cell_of(line: int) -> str:
        current = cells[0].index if cells else 0
        for cell in cells:
            if cell.first_line <= line:
                current = cell.index
        return str(current)

    result.accesses = [
        replace(a, attributes=freeze_attributes({**a.attributes, "cell": cell_of(a.location.line)}))
        for a in result.accesses
    ]
    return result
