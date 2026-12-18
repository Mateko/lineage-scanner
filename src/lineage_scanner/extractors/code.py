"""Source code in any programming language."""

from __future__ import annotations

from dataclasses import replace

from lineage_scanner.analysis.code.frontends.lexical import LexicalFrontend
from lineage_scanner.analysis.code.frontends.python_ast import PythonFrontend
from lineage_scanner.analysis.code.frontends.treesitter import TreeSitterFrontend, treesitter_available
from lineage_scanner.analysis.code.model import CodeModel, Frontend, FrontendError
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import PROGRAMMING_LANGUAGES, Language
from lineage_scanner.domain.models import Diagnostic, ExtractionResult, Severity, SourceLocation
from lineage_scanner.extractors.base import Extractor


class FrontendFactory:
    """Chooses the best available frontend for a language (Strategy)."""

    def __init__(self, backend: str = "auto") -> None:
        self._backend = backend

    def candidates(self, language: Language) -> list[Frontend]:
        frontends: list[Frontend] = []
        if language is Language.PYTHON and self._backend != "lexical":
            frontends.append(PythonFrontend())
        elif self._backend in {"auto", "treesitter"} and treesitter_available(language):
            frontends.append(TreeSitterFrontend(language))
        frontends.append(LexicalFrontend(language))
        return frontends

    def parse(self, source: str, path: str, language: Language) -> tuple[CodeModel, list[str]]:
        """Parse with the first frontend that succeeds; return notes about fallbacks."""
        notes: list[str] = []
        for frontend in self.candidates(language):
            try:
                return frontend.parse(source, path), notes
            except FrontendError as error:
                notes.append(f"{frontend.name} failed ({error}); falling back")
        return CodeModel(language=language.value), notes


class CodeExtractor(Extractor):
    name = "code"
    priority = 10

    def supports(self, file: SourceFile, head: str) -> bool:
        return file.language in PROGRAMMING_LANGUAGES

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        factory = FrontendFactory(self.context.config.parser_backend)
        model, notes = factory.parse(content, file.relative_path, file.language)
        job = replace(self.job(file), entry_point=model.entry_point)
        result = self.context.code.analyze(model, job, file.relative_path)
        result.diagnostics.extend(
            Diagnostic(SourceLocation(file.relative_path), note, Severity.INFO, self.name) for note in notes
        )
        return result
