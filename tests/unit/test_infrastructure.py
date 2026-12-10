from __future__ import annotations

import csv
import io
import json
from pathlib import Path, PurePath

import pytest

from lineage_scanner.config import ConfigError, ScanConfig
from lineage_scanner.discovery.files import DiscoveryOptions, FileDiscovery
from lineage_scanner.discovery.languages import Language, detect_language
from lineage_scanner.domain.graph import LineageGraphBuilder
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    ColumnMapping,
    Dataset,
    DatasetKind,
    ExtractionResult,
    Flow,
    Job,
    SourceLocation,
    TransformationType,
)
from lineage_scanner.exporters import ExportContext, available_exporters, get_exporter
from lineage_scanner.serialization import graph_from_dict, graph_to_dict


@pytest.mark.parametrize(
    ("name", "first_line", "expected"),
    [
        ("etl.py", "", Language.PYTHON),
        ("Job.scala", "", Language.SCALA),
        ("model.sql", "", Language.SQL),
        ("x.ipynb", "", Language.NOTEBOOK),
        (".env.production", "", Language.DOTENV),
        ("main.tf", "", Language.HCL),
        ("Jenkinsfile", "", Language.GROOVY),
        ("run", "#!/usr/bin/env python3", Language.PYTHON),
        ("deploy", "#!/bin/bash", Language.SHELL),
        ("image.png", "", None),
    ],
)
def test_language_detection(name: str, first_line: str, expected: Language | None) -> None:
    assert detect_language(PurePath(name), first_line) is expected


def test_discovery_respects_gitignore_excludes_and_binaries(tmp_path: Path) -> None:
    (tmp_path / ".gitignore").write_text("secret_dir/\n*.log\n")
    (tmp_path / "app.py").write_text("x = 1\n")
    (tmp_path / "debug.log").write_text("log")
    (tmp_path / "secret_dir").mkdir()
    (tmp_path / "secret_dir" / "a.py").write_text("x = 2\n")
    (tmp_path / "node_modules").mkdir()
    (tmp_path / "node_modules" / "lib.js").write_text("x")
    (tmp_path / "pkg").mkdir()
    (tmp_path / "pkg" / ".gitignore").write_text("generated.py\n")
    (tmp_path / "pkg" / "generated.py").write_text("x = 3\n")
    (tmp_path / "pkg" / "real.sql").write_text("SELECT 1 FROM t")
    (tmp_path / "blob.py").write_bytes(b"\x00\x01binary")
    (tmp_path / "empty.py").write_text("")
    found = {f.relative_path for f in FileDiscovery().discover(tmp_path)}
    assert found == {"app.py", "pkg/real.sql"}
    only_sql = FileDiscovery(DiscoveryOptions(include=("*.sql",))).discover(tmp_path)
    assert [f.relative_path for f in only_sql] == ["pkg/real.sql"]
    everything = {f.relative_path for f in FileDiscovery(DiscoveryOptions(respect_gitignore=False)).discover(tmp_path)}
    assert "secret_dir/a.py" in everything


def test_config_loading(tmp_path: Path) -> None:
    (tmp_path / ".lineage-scanner.yml").write_text(
        "sql-dialect: snowflake\nexclude: ['tests/**']\nrule_files: [r.yml]\n"
    )
    config = ScanConfig.load(tmp_path, overrides={"workers": 2, "project": None})
    assert config.sql_dialect == "snowflake"
    assert config.exclude == ("tests/**",)
    assert config.workers == 2
    assert Path(config.rule_files[0]).name == "r.yml"
    assert config.project_name(tmp_path) == tmp_path.name
    (tmp_path / ".lineage-scanner.yml").write_text("unknown_option: 1\n")
    with pytest.raises(ConfigError):
        ScanConfig.load(tmp_path)


def test_pyproject_config(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[tool.lineage-scanner]\nsql_namespace = "dwh"\n')
    assert ScanConfig.load(tmp_path).sql_namespace == "dwh"


def _graph():  # type: ignore[no-untyped-def]
    job = Job("proj", "etl.py", "python")
    raw = Dataset("warehouse", "raw.trades", DatasetKind.TABLE)
    out = Dataset("s3://lake", "pnl.parquet", DatasetKind.OBJECT_STORE)
    location = SourceLocation("etl.py", 7)
    result = ExtractionResult(
        "etl.py", "python", [job],
        [Access(raw, AccessMode.READ, job, location, "test", 0.9, "pd.read_sql(...)"),
         Access(out, AccessMode.WRITE, job, location, "test", 0.9, "</script><script>alert(1)</script>")],
        [Flow(raw, out, job, location, "test", 0.9, (ColumnMapping("pnl", "qty", TransformationType.AGGREGATION),))],
    )  # fmt: skip
    return LineageGraphBuilder().add(result).build()


def test_json_roundtrip() -> None:
    graph = _graph()
    restored = graph_from_dict(json.loads(json.dumps(graph_to_dict(graph))))
    assert restored.datasets == graph.datasets
    assert restored.flows == graph.flows
    assert restored.accesses == graph.accesses


def test_every_exporter_renders() -> None:
    graph = _graph()
    context = ExportContext(root="/repo", project="proj", generated_at="2026-01-01T00:00:00+00:00")
    assert set(available_exporters()) >= {"json", "openlineage", "html", "mermaid", "dot", "csv", "markdown"}
    for name in available_exporters():
        rendered = get_exporter(name).render(graph, context)
        assert "raw.trades" in rendered, name
    with pytest.raises(ValueError, match="Unknown format"):
        get_exporter("pdf")


def test_openlineage_events() -> None:
    exporter = get_exporter("openlineage")
    context = ExportContext(root="/repo", project="proj", generated_at="2026-01-01T00:00:00+00:00")
    (event,) = [json.loads(line) for line in exporter.render(_graph(), context).splitlines()]
    assert event["eventType"] == "COMPLETE"
    assert event["job"] == {**event["job"], "namespace": "proj", "name": "etl.py"}
    assert event["inputs"][0] == {"namespace": "warehouse", "name": "raw.trades", "facets": {}}
    output = event["outputs"][0]
    assert (output["namespace"], output["name"]) == ("s3://lake", "pnl.parquet")
    field = output["facets"]["columnLineage"]["fields"]["pnl"]["inputFields"][0]
    assert field["field"] == "qty"
    assert field["transformations"][0] == {"type": "DIRECT", "subtype": "AGGREGATION", "description": "",
                                           "masking": False}  # fmt: skip
    again = json.loads(exporter.render(_graph(), context).splitlines()[0])
    assert again["run"]["runId"] == event["run"]["runId"], "runId must be deterministic"


def test_html_escapes_script_injection() -> None:
    rendered = get_exporter("html").render(_graph(), ExportContext())
    assert "</script><script>alert(1)" not in rendered
    assert "<\\/script>" in rendered


def test_csv_and_mermaid() -> None:
    rows = list(csv.DictReader(io.StringIO(get_exporter("csv").render(_graph(), ExportContext()))))
    assert {r["id"] for r in rows} == {"warehouse://raw.trades", "s3://lake/pnl.parquet"}
    mermaid = get_exporter("mermaid").render(_graph(), ExportContext())
    assert mermaid.startswith("flowchart LR") and "-->" in mermaid
