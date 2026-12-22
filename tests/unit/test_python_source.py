"""Python newer than the interpreter, and what the events say of files that were not read."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from lineage_scanner.analysis.code.python_source import parse_python
from lineage_scanner.config import ScanConfig
from lineage_scanner.exporters.base import ExportContext
from lineage_scanner.exporters.openlineage import OpenLineageExporter
from lineage_scanner.pipeline.scanner import Scanner


def test_exceptions_without_parentheses_are_read() -> None:
    tree = parse_python("try:\n    a()\nexcept ValueError, os.error:\n    b()\nc()\n")
    (handler,) = [n for n in ast.walk(tree) if isinstance(n, ast.ExceptHandler)]
    assert isinstance(handler.type, ast.Tuple) and len(handler.type.elts) == 2
    assert tree.body[-1].lineno == 5


def test_other_errors_are_those_of_the_source() -> None:
    with pytest.raises(SyntaxError) as raised:
        parse_python("try:\n    a()\nexcept A, B:\n    b(\n")
    assert raised.value.lineno in (3, 4)


def _events(root: Path) -> list[dict]:
    graph = Scanner(ScanConfig(workers=1, load_plugins=False)).scan(root).graph
    return OpenLineageExporter().events(graph, ExportContext(root=str(root), project="p"))


def test_the_events_name_files_that_were_not_read(tmp_path: Path) -> None:
    (tmp_path / "good.py").write_text("import pandas as pd\npd.read_csv('a.csv').to_csv('b.csv')\n")
    assert not any("lineageScanner_diagnostics" in e.get("job", {}).get("facets", {}) for e in _events(tmp_path))
    (tmp_path / "bad.py").write_text("def broken(:\n    pass\n")
    found = [e["job"]["facets"].get("lineageScanner_diagnostics") for e in _events(tmp_path) if "job" in e]
    assert [d["path"] for d in found[0]["diagnostics"]] == ["bad.py"] and not any(found[1:])
