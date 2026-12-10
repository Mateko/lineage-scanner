from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from lineage_scanner.analysis.code.frontends.lexical import LexicalFrontend
from lineage_scanner.analysis.code.frontends.python_ast import PythonFrontend
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language, detect_language
from lineage_scanner.domain.models import ExtractionResult, Job
from lineage_scanner.extractors.base import ExtractionContext
from lineage_scanner.extractors.registry import ExtractorRegistry, build_context

FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE_REPO = FIXTURES / "sample_repo"

AnalyzeCode = Callable[..., ExtractionResult]
ExtractFile = Callable[[str, str], ExtractionResult]


@pytest.fixture(scope="session")
def sample_repo() -> Path:
    return SAMPLE_REPO


@pytest.fixture(scope="session")
def context() -> ExtractionContext:
    return build_context(ScanConfig(load_plugins=False), "test")


@pytest.fixture(scope="session")
def analyze_code(context: ExtractionContext) -> AnalyzeCode:
    """Analyse a source snippet with the frontend a real scan would pick (lexical for non-Python)."""

    def run(source: str, language: str = "python", path: str = "snippet") -> ExtractionResult:
        frontend = PythonFrontend() if language == "python" else LexicalFrontend(language)
        model = frontend.parse(source, path)
        return context.code.analyze(model, Job("test", path, language), path)

    return run


@pytest.fixture(scope="session")
def extract_file(tmp_path_factory: pytest.TempPathFactory) -> ExtractFile:
    """Write ``content`` to ``name`` and run the extractor the registry selects for it."""
    registry = ExtractorRegistry.create(ScanConfig(load_plugins=False), "test")
    directory = tmp_path_factory.mktemp("files")

    def run(name: str, content: str) -> ExtractionResult:
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        language = detect_language(path, content.split("\n", 1)[0]) or Language.YAML
        file = SourceFile(path=path, relative_path=name, language=language, size=len(content))
        extractor = registry.select(file, content[:4096])
        assert extractor is not None, f"no extractor for {name}"
        return extractor.extract(file, content)

    return run


def ids(result: ExtractionResult, mode: str | None = None) -> set[str]:
    return {a.dataset.id for a in result.accesses if mode is None or a.mode.value == mode}


def flows(result: ExtractionResult) -> set[tuple[str, str]]:
    return {(f.source.id, f.target.id) for f in result.flows}
