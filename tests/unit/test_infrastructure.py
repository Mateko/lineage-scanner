from __future__ import annotations

import csv
import io
import json
from pathlib import Path, PurePath

import pytest

from lineage_scanner.config import ConfigError, ScanConfig
from lineage_scanner.discovery.files import DiscoveryOptions, FileDiscovery, is_migration_path, is_test_path
from lineage_scanner.discovery.languages import Language, detect_language
from lineage_scanner.domain.graph import LineageGraph, LineageGraphBuilder
from lineage_scanner.domain.models import (
    DATASET_LEVEL,
    Access,
    AccessMode,
    ColumnMapping,
    Dataset,
    DatasetKind,
    DatasetSchema,
    ExtractionResult,
    Flow,
    Job,
    SchemaField,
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


@pytest.mark.parametrize(
    ("path", "test"),
    [
        ("backend/tests/api/test_users.py", True), ("frontend/e2e/helpers.ts", True), ("src/a.spec.tsx", True),
        ("src/__tests__/a.ts", True), ("pkg/store_test.go", True), ("src/test/java/x/FooTest.java", True),
        ("conftest.py", True), ("spec/models/user_spec.rb", True), ("api/spec/openapi.yaml", False),
        ("app/latest.py", False), ("contest/results.py", False), ("etl/attest.py", False),
    ],
)  # fmt: skip
def test_test_code_is_known_by_the_conventions_of_its_frameworks(path: str, test: bool) -> None:
    assert is_test_path(path) is test


@pytest.mark.parametrize(
    ("path", "migration"),
    [
        ("shop/orders/migrations/0007_tax.py", True), ("db/migrate/20240102030405_add_tax.rb", True),
        ("src/main/resources/db/migration/V2__tax.sql", True), ("migrations/versions/3f2a9b1c7d4e_tax.py", True),
        ("db/migrations/postgres/000012_tax.up.sql", True), ("db/revisions/tenant-migration.sql", True),
        ("app/customer_migration/service.py", False), ("web/settings/migrations/review.tsx", False),
        ("docs/versions/index.md", False), ("etl/2024_load.py", False),
    ],
)  # fmt: skip
def test_migrations_are_known_by_the_conventions_of_their_tools(path: str, migration: bool) -> None:
    assert is_migration_path(path) is migration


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


def _described():  # type: ignore[no-untyped-def]
    """:func:`_graph` with the schemas of both datasets: a table's columns and the output's fields."""
    raw = Dataset("warehouse", "raw.trades", DatasetKind.TABLE)
    out = Dataset("s3://lake", "pnl.parquet", DatasetKind.OBJECT_STORE)
    return _graph().with_schemas([
        DatasetSchema(raw, (SchemaField("qty", "BIGINT", False, True, "Traded quantity"), SchemaField("px")),
                      "ddl.sql", "schema.declared"),
        DatasetSchema(out, (SchemaField("desk", "string"),), "pnl.avsc", "test"),
    ])  # fmt: skip


def test_json_roundtrip() -> None:
    graph = _described()
    data = json.loads(json.dumps(graph_to_dict(graph)))
    restored = graph_from_dict(data)
    assert restored.datasets == graph.datasets
    assert restored.flows == graph.flows
    assert restored.accesses == graph.accesses
    assert restored.schemas == graph.schemas
    (_, raw) = data["schemas"]  # by dataset id
    assert raw == {"dataset": "warehouse://raw.trades", "source": "ddl.sql", "detector": "schema.declared",
                   "fields": [{"name": "qty", "type": "BIGINT", "nullable": False, "primary_key": True,
                               "description": "Traded quantity"}, {"name": "px", "type": ""}]}  # fmt: skip
    assert graph_from_dict({k: v for k, v in data.items() if k != "schemas"}).schemas == {}, "1.1 documents load"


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
    source = event["inputs"][0]
    assert (source["namespace"], source["name"]) == ("warehouse", "raw.trades")
    assert source["facets"]["datasetType"]["datasetType"] == "TABLE" and "schema" not in source["facets"]
    output = event["outputs"][0]
    assert (output["namespace"], output["name"]) == ("s3://lake", "pnl.parquet")
    field = output["facets"]["columnLineage"]["fields"]["pnl"]["inputFields"][0]
    assert field["field"] == "qty"
    assert field["transformations"][0] == {"type": "DIRECT", "subtype": "AGGREGATION", "description": "",
                                           "masking": False}  # fmt: skip
    again = json.loads(exporter.render(_graph(), context).splitlines()[0])
    assert again["run"]["runId"] == event["run"]["runId"], "runId must be deterministic"


def test_openlineage_schema_facets_carry_types_and_descriptions() -> None:
    context = ExportContext(generated_at="2026-01-01T00:00:00+00:00")
    (event,) = [json.loads(line) for line in get_exporter("openlineage").render(_described(), context).splitlines()]
    assert event["inputs"][0]["facets"]["schema"]["fields"] == [
        {"name": "qty", "type": "BIGINT", "description": "Traded quantity"}, {"name": "px"},
    ]  # fmt: skip
    output = event["outputs"][0]["facets"]
    assert output["schema"]["fields"] == [{"name": "desk", "type": "string"}, {"name": "pnl"}], "then lineage fields"
    assert output["lineageScanner_declaration"]["inferred"] == ["pnl"], "no schema declares it"


def test_html_escapes_script_injection() -> None:
    rendered = get_exporter("html").render(_graph(), ExportContext())
    assert "</script><script>alert(1)" not in rendered
    assert "<\\/script>" in rendered


def test_csv_and_mermaid() -> None:
    rows = list(csv.DictReader(io.StringIO(get_exporter("csv").render(_graph(), ExportContext()))))
    assert {r["id"] for r in rows} == {"warehouse://raw.trades", "s3://lake/pnl.parquet"}
    mermaid = get_exporter("mermaid").render(_graph(), ExportContext())
    assert mermaid.startswith("flowchart LR") and "-->" in mermaid


def _indirect_graph() -> LineageGraph:
    job = Job("proj", "etl.sql", "sql")
    trades, out = (
        Dataset("warehouse", "raw.trades", DatasetKind.TABLE),
        Dataset("warehouse", "mart.pos", DatasetKind.TABLE),
    )
    columns = (
        ColumnMapping("qty", "qty", TransformationType.AGGREGATION),
        ColumnMapping("qty", "side", TransformationType.CONDITIONAL),
        ColumnMapping("qty", "qty", TransformationType.TRANSFORMATION),
        ColumnMapping(DATASET_LEVEL, "status", TransformationType.FILTER),
        ColumnMapping(DATASET_LEVEL, "sym", TransformationType.GROUP_BY),
    )
    flow = Flow(trades, out, job, SourceLocation("etl.sql", 1), "sql.file", 0.9, columns)
    return LineageGraphBuilder().add(ExtractionResult("etl.sql", "sql", jobs=[job], flows=[flow])).build()


def test_openlineage_indirect_and_dataset_level_lineage() -> None:
    context = ExportContext(root="/repo", project="proj", generated_at="2026-01-01T00:00:00+00:00")
    (event,) = [
        json.loads(line) for line in get_exporter("openlineage").render(_indirect_graph(), context).splitlines()
    ]
    facets = event["outputs"][0]["facets"]
    lineage = facets["columnLineage"]
    assert set(lineage["fields"]) == {"qty"}, "dataset-level mappings must not become output fields"
    assert [f["name"] for f in facets["schema"]["fields"]] == ["qty"]
    by_field = {f["field"]: [(t["type"], t["subtype"]) for t in f["transformations"]]
                for f in lineage["fields"]["qty"]["inputFields"]}  # fmt: skip
    assert by_field == {
        "qty": [("DIRECT", "AGGREGATION"), ("DIRECT", "TRANSFORMATION")],
        "side": [("INDIRECT", "CONDITIONAL")],
    }
    assert [
        (f["field"], f["transformations"][0]["type"], f["transformations"][0]["subtype"]) for f in lineage["dataset"]
    ] == [
        ("status", "INDIRECT", "FILTER"),
        ("sym", "INDIRECT", "GROUP_BY"),
    ]


def test_json_roundtrip_keeps_dataset_level_mappings() -> None:
    graph = _indirect_graph()
    data = graph_to_dict(graph)
    dataset_level = [c for c in data["flows"][0]["columns"] if c["target"] is None]
    assert {(c["source"], c["type"], c["transformation"]) for c in dataset_level} == {
        ("status", "INDIRECT", "FILTER"),
        ("sym", "INDIRECT", "GROUP_BY"),
    }
    assert graph_from_dict(json.loads(json.dumps(data))).flows == graph.flows
    for name in available_exporters():  # every renderer copes with empty target columns
        assert "raw.trades" in get_exporter(name).render(graph, ExportContext())
