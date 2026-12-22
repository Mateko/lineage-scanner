"""End-to-end: scan the polyglot sample repository and check the lineage that matters."""

from __future__ import annotations

import json
import re
from importlib import import_module
from pathlib import Path

import pytest
from rich.console import Console
from typer.testing import CliRunner

from lineage_scanner import scan
from lineage_scanner.cli.app import app
from lineage_scanner.config import ScanConfig
from lineage_scanner.exporters import ExportContext
from lineage_scanner.exporters.entitix import entitix_document
from lineage_scanner.pipeline.scanner import Scanner, ScanResult
from tests.entitix_import import import_document

SECRETS = ("SuperSecret123", "TopSecretPwd", "password=pw&", "password=secret")


@pytest.fixture(scope="module")
def result(sample_repo: Path) -> ScanResult:
    return Scanner(ScanConfig(load_plugins=False, workers=1)).scan(sample_repo)


def _edges(result: ScanResult) -> set[tuple[str, str]]:
    return {(f.source.id, f.target.id) for f in result.graph.flows}


def test_every_file_is_handled(result: ScanResult) -> None:
    assert result.graph.files_scanned == len(result.files) == 28
    assert not [d for d in result.graph.diagnostics if d.severity.value == "error"]


@pytest.mark.parametrize(
    "dataset",
    [
        "https://api.pricevendor.com/v2/eod/{day}",  # python requests
        "yfinance://SPY",  # market data vendor
        "warehouse://ref.instruments",  # pandas.read_sql
        "s3://quant-lake/trades",  # spark (python)
        "warehouse://mart.daily_pnl",  # sql file
        "warehouse://stg_fills",  # dbt
        "kafka://exec.reports.v1",  # java kafka + yaml config
        "postgres://oms-db.prod:5432/oms",  # jdbc url
        "https://md.exchange-feed.io/v1/quotes/{symbol}",  # typescript axios
        "warehouse://pos.positions",  # go database/sql
        "s3://quant-lake/prices/latest.parquet",  # go aws sdk struct literal
        "s3://quant-lake/risk/exposure_usd",  # scala spark
        "file://data/factors/fama_french.csv",  # R
        "postgres://warehouse.internal:5439/analytics",  # .env
        "https://positions.quant.internal/api/positions/{account}",  # openapi
        "postgres://research",  # terraform
        "file://data/raw/eod_latest.csv",  # shell
        "redis://cache",  # docker compose
        "warehouse://research.signals",  # notebook %%sql
        "s3://quant-lake/reports/daily_pnl",  # airflow asset
        "glue://market.vwap",  # cloudformation athena named query
        "kafka://cdc.oms.fills",  # debezium connector (strimzi)
        "bigquery://research_prod.top_signals",  # terraform view (variable resolved)
        "s3://quant-features/",  # terraform module call (argument resolved)
        "glue://features.carry",  # terraform module call (for_each over an argument)
    ],
)
def test_data_sources_from_every_ecosystem(result: ScanResult, dataset: str) -> None:
    assert dataset in result.graph.datasets


@pytest.mark.parametrize(
    "edge",
    [
        ("warehouse://raw.trades", "warehouse://mart.daily_pnl"),
        ("warehouse://oms.fills", "warehouse://stg_fills"),
        ("warehouse://stg_fills", "warehouse://fct_positions"),
        ("s3://quant-lake/trades", "warehouse://risk.exposures"),
        ("warehouse://exposures_v", "warehouse://risk.var_inputs"),
        ("warehouse://oms.exec_reports", "warehouse://oms.fills"),
        ("warehouse://ref.instruments", "file://data/curated/prices/{day}.parquet"),
        ("file://data/curated/prices/{day}.parquet", "s3://quant-lake/prices/{day}.parquet"),
        ("s3://vendor-drop/eod/latest.csv", "file://data/raw/eod_latest.csv"),
        ("s3://quant-lake/signals/momentum.parquet", "file://output/signals_review.csv"),
        ("warehouse://ticks.quotes_stage", "warehouse://ticks.quotes"),
        # `run("2024-01-02")` materialises the parameterised paths of `run` (linked at the call site)
        ("https://api.pricevendor.com/v2/eod/2024-01-02", "file://data/curated/prices/2024-01-02.parquet"),
        ("warehouse://ref.instruments", "file://data/curated/prices/2024-01-02.parquet"),
        ("file://data/curated/prices/2024-01-02.parquet", "s3://quant-lake/prices/2024-01-02.parquet"),
        ("warehouse://oms.fills", "warehouse://raw.fills"),  # airflow SQL operator
        ("warehouse://oms.fills", "kafka://cdc.oms.fills"),  # debezium CDC
        ("kafka://exec.reports.v1", "s3://quant-archive/oms/exec.reports.v1"),  # S3 sink connector
        ("kinesis://md-ticks", "firehose://md-ticks-to-lake"),
        ("firehose://md-ticks-to-lake", "s3://quant-lake/ticks"),
        ("s3://quant-lake/ticks", "glue://market.ticks"),
        ("glue://market.ticks", "glue://market.vwap"),
        ("bigquery://research_prod.signals", "bigquery://research_prod.top_signals"),  # terraform view
        ("glue://market.vwap", "glue://market.vwap_daily"),  # step functions athena task
        ("warehouse://oms.fills", "s3://quant-lake/dms/oms/fills"),  # dms replication task
        ("s3://quant-lake/dagster/curated/daily_prices", "snowflake://analytics.signals.momentum"),  # io managers
        ("s3://quant-features/momentum", "glue://features.momentum"),  # terraform module call
    ],
)
def test_key_lineage_edges(result: ScanResult, edge: tuple[str, str]) -> None:
    assert edge in _edges(result)


def test_cross_language_impact_analysis(result: ScanResult) -> None:
    downstream = {d.id for d in result.graph.downstream("warehouse://raw.eod_prices")}
    assert {"warehouse://staging.prices", "warehouse://mart.daily_prices", "warehouse://risk.exposures"} <= downstream
    upstream = {d.id for d in result.graph.upstream("warehouse://fct_positions")}
    assert {"warehouse://stg_fills", "warehouse://oms.fills", "warehouse://oms.exec_reports"} <= upstream


def test_airflow_tasks_are_jobs(result: ScanResult) -> None:
    jobs = {job.name: job for job in result.graph.jobs.values()}
    assert jobs["eod.export_report"].parent == "eod"
    assert jobs["eod.export_report"].upstream == ("eod.stage_fills",)
    owners = {f.job.name for f in result.graph.flows_between("warehouse://mart.daily_pnl",
                                                             "s3://quant-lake/reports/daily_pnl/latest.parquet")}  # fmt: skip
    assert owners == {"eod.export_report"}


def test_step_function_states_are_jobs(result: ScanResult) -> None:
    jobs = {job.name: job for job in result.graph.jobs.values()}
    assert jobs["vwap-refresh.PublishVwap"].parent == "vwap-refresh"
    assert jobs["vwap-refresh.PublishVwap"].upstream == ("vwap-refresh.RecomputeVwap",)
    (flow,) = result.graph.flows_between("glue://market.vwap", "glue://market.vwap_daily")
    assert flow.job.name == "vwap-refresh.RecomputeVwap"
    downstream = {d.id for d in result.graph.downstream("warehouse://oms.exec_reports")}
    assert "s3://quant-lake/dms/oms/fills" in downstream  # code -> oms.fills -> DMS -> the lake


def test_dagster_assets_are_jobs(result: ScanResult) -> None:
    jobs = {job.name: job for job in result.graph.jobs.values()}
    assert jobs["research.momentum"].upstream == ("research.curated/daily_prices",)
    owners = {a.job.name for a in result.graph.accesses
              if a.dataset.id == "s3://quant-lake/signals/momentum_dagster.parquet"}  # fmt: skip
    assert owners == {"research.momentum"}


def test_column_lineage_survives_end_to_end(result: ScanResult) -> None:
    (flow,) = result.graph.flows_between("warehouse://raw.trades", "warehouse://mart.daily_pnl")
    assert {(c.target_column, c.source_column, c.transformation.value) for c in flow.columns} >= {
        ("pnl", "qty", "AGGREGATION"),
        ("trade_date", "trade_date", "IDENTITY"),
    }


def test_the_entitix_export_imports_without_losing_a_flow(result: ScanResult) -> None:
    document = entitix_document(result.graph, ExportContext(project="sample_repo"))
    imported = import_document(document)
    assert imported.errors == []
    assert not imported.skipped
    written = {(f"{m['source_table']}.{m['source_column']}", f"{m['target_table']}.{m['target_column']}")
               for m in document["mappings"] if m["target_table"]}  # fmt: skip
    assert imported.flows == written
    assert imported.flows >= {
        ("raw.trades.qty", "mart.daily_pnl.pnl"),
        ("ref.desks.name", "mart.daily_pnl.desk"),  # also a join key of the query
        ("mart.daily_pnl.desk", "mart.v_desk_pnl.desk"),
        ("stg_fills.qty", "fct_positions.position"),  # one column, two targets
        ("stg_fills.qty", "fct_positions.cost_basis"),
        ("mart.daily_prices.*", "risk.exposures.*"),
        ("mart.daily_prices.*", "exposures_v.*"),
    }


def test_tables_and_api_endpoints_have_their_declared_columns(result: ScanResult) -> None:
    def fields(dataset: str) -> list[tuple[str, str, bool | None]]:
        return [(f.name, f.data_type, f.nullable) for f in result.graph.schemas[dataset].fields]

    assert fields("warehouse://mart.daily_pnl") == [
        ("trade_date", "DATE", False), ("desk", "VARCHAR(64)", False), ("pnl", "DECIMAL(18, 2)", None),
    ]  # fmt: skip
    assert fields("bigquery://research_prod.signals")[0] == ("symbol", "STRING", True)
    positions = result.graph.schemas["warehouse://fct_positions"].fields
    assert [(f.name, f.data_type, f.nullable, f.description) for f in positions][:2] == [
        ("account", "varchar", False, "Trading account"), ("position", "", None, "Net quantity held"),
    ], "dbt documentation completes the columns the model's query gives"  # fmt: skip
    assert fields("https://positions.quant.internal/api/positions/{account}") == [
        ("account", "varchar(32)", False), ("symbol", "string", False), ("quantity", "bigint", False),
        ("cost_basis", "decimal", True),
    ]  # fmt: skip
    assert [name for name, *_ in fields("https://positions.quant.internal/api/orders")] == [
        "symbol", "side", "quantity", "limit_price", "order_id", "accepted_at",
    ], "what the endpoint is sent, then what it returns"  # fmt: skip
    document = entitix_document(result.graph, ExportContext(project="sample_repo"))
    columns = {(c["table_name"], c["name"]): c for c in document["columns"]}
    orders = [name for table, name in columns if table == "orders API · positions.quant.internal"]
    assert orders == ["symbol", "side", "quantity", "limit_price", "order_id", "accepted_at"], "the fields of the API"
    assert columns["orders API · positions.quant.internal", "order_id"]["data_type"] == "uuid"
    assert not [name for _, name in columns if name.startswith("/")], "a path is no attribute"
    assert columns["mart.daily_pnl", "pnl"]["data_type"] == "DECIMAL(18, 2)"
    assert import_document(document).errors == []


def test_no_secret_leaks_in_any_format(sample_repo: Path, tmp_path: Path) -> None:
    runner = CliRunner()
    outcome = runner.invoke(
        app,
        [
            "scan", str(sample_repo), "-o", str(tmp_path), "-q", "--workers", "1",
            *[arg for name in ("json", "html", "csv", "markdown", "openlineage", "mermaid", "dot", "entitix") for arg in ("-f", name)],
        ],
    )  # fmt: skip
    assert outcome.exit_code == 0, outcome.output
    for path in tmp_path.iterdir():
        content = path.read_text(encoding="utf-8")
        for secret in SECRETS:
            assert secret not in content, f"{secret} leaked into {path.name}"
        assert not re.search(r"://[^/\s:@]+:[^/\s@*]+@", content), f"credentials in URI inside {path.name}"


def test_parallel_and_sequential_scans_agree(
    sample_repo: Path, result: ScanResult, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("lineage_scanner.pipeline.scanner._PARALLEL_THRESHOLD", 1)
    parallel = scan(sample_repo, config=ScanConfig(load_plugins=False, workers=2))
    assert set(parallel.graph.datasets) == set(result.graph.datasets)
    assert _edges(parallel) == _edges(result)


def test_a_scan_does_not_read_the_reports_of_the_last_one(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    (repo / "jobs").mkdir(parents=True)
    (repo / "jobs" / "load.py").write_text('import pandas as pd\npd.read_csv("data/prices.csv")\n', encoding="utf-8")
    runner = CliRunner()

    def scanned(output: Path) -> set[str]:
        """The files evidence of the scan comes from."""
        outcome = runner.invoke(app, ["scan", str(repo), "-o", str(output), "-f", "json", "-q", "--workers", "1"])
        assert outcome.exit_code == 0, outcome.output
        report = json.loads((output / "lineage.json").read_text(encoding="utf-8"))
        return {a["location"]["path"] for a in report["accesses"]}

    assert scanned(repo / "reports") == {"jobs/load.py"}
    assert scanned(repo / "reports") == {"jobs/load.py"}, "the output directory inside the repository is skipped"
    (repo / "lineage-report").mkdir()
    (repo / "lineage-report" / "lineage.json").write_text(
        (repo / "reports" / "lineage.json").read_text(encoding="utf-8"), encoding="utf-8"
    )
    assert scanned(tmp_path / "elsewhere") == {"jobs/load.py", "reports/lineage.json"}, "and the default one"


def test_cli_commands(sample_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    runner = CliRunner()
    scanned = runner.invoke(app, ["scan", str(sample_repo), "-o", str(tmp_path), "-f", "json", "-q"])
    assert scanned.exit_code == 0, scanned.output
    report = tmp_path / "lineage.json"
    assert json.loads(report.read_text())["stats"]["files"] == 28

    impact = runner.invoke(app, ["impact", str(report), "raw.eod_prices"])
    assert impact.exit_code == 0 and "mart.daily_prices" in impact.output
    upstream = runner.invoke(app, ["impact", str(report), "fct_positions", "--upstream"])
    assert "oms.fills" in upstream.output
    ambiguous = runner.invoke(app, ["impact", str(report), "quant-lake"])
    assert ambiguous.exit_code == 1

    inventory = runner.invoke(app, ["inventory", str(sample_repo), "--json", "--kind", "market_data"])
    assert inventory.exit_code == 0
    assert {row["id"] for row in json.loads(inventory.output)} >= {"yfinance://SPY", "quantmod://AAPL"}

    for command in (["rules", "--search", "yfinance"], ["languages"], ["formats"], ["--version"]):
        outcome = runner.invoke(app, command)
        assert outcome.exit_code == 0, (command, outcome.output)
    with monkeypatch.context() as patch:
        patch.setattr(
            import_module("lineage_scanner.cli.app"), "stdout", Console(width=200)
        )  # wide enough to break no description
        assert "imports into Entitix" in runner.invoke(app, ["formats"]).output

    assert "Entitix" not in scanned.output  # quiet
    hinted = runner.invoke(app, ["scan", str(sample_repo), "-o", str(tmp_path / "e")])  # the default formats
    assert hinted.exit_code == 0, hinted.output
    assert {p.name for p in (tmp_path / "e").iterdir()} == {"lineage.json", "lineage.html", "lineage.ndjson"}
    assert "Import lineage.ndjson into Entitix" in " ".join(hinted.stderr.split())
    assert "Entitix" not in hinted.stdout  # stdout lists the files written
    assert runner.invoke(app, ["scan", str(sample_repo), "-f", "pdf"]).exit_code == 2


def test_schema_aware_lineage_from_repository_ddl(result: ScanResult) -> None:
    relation = result.catalog.lookup("mart.daily_pnl")
    assert relation is not None and relation.columns == ("trade_date", "desk", "pnl")
    (flow,) = result.graph.flows_between("warehouse://mart.daily_pnl", "warehouse://mart.v_desk_pnl")
    assert {(c.target_column, c.source_column, c.transformation.value) for c in flow.columns} == {
        ("trade_date", "trade_date", "IDENTITY"),
        ("desk", "desk", "IDENTITY"),
        ("pnl", "pnl", "IDENTITY"),
        ("", "desk", "FILTER"),
    }


def test_infrastructure_schemas_expand_views(result: ScanResult) -> None:
    relation = result.catalog.lookup("research_prod.signals")
    assert relation is not None and relation.columns == ("symbol", "score", "as_of")
    (flow,) = result.graph.flows_between("bigquery://research_prod.signals", "bigquery://research_prod.top_signals")
    assert {(c.target_column, c.source_column, c.transformation.value) for c in flow.columns} == {
        ("symbol", "symbol", "IDENTITY"),
        ("score", "score", "IDENTITY"),
        ("as_of", "as_of", "IDENTITY"),
        ("", "score", "FILTER"),
    }
    assert (flow.location.path, flow.location.line) == ("infra/bigquery.tf", 24)


def test_cli_accepts_schema_files(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "etl.sql").write_text("INSERT INTO mart.out SELECT * FROM raw.trades", encoding="utf-8")
    schema = tmp_path / "schema.yml"
    schema.write_text("raw:\n  trades: [sym, qty]\n", encoding="utf-8")
    outcome = CliRunner().invoke(
        app, ["scan", str(repo), "-o", str(tmp_path / "out"), "-f", "json", "-q", "--schema", str(schema)]
    )
    assert outcome.exit_code == 0, outcome.output
    report = json.loads((tmp_path / "out" / "lineage.json").read_text(encoding="utf-8"))
    (flow,) = report["flows"]
    assert {c["target"] for c in flow["columns"]} == {"sym", "qty"}


@pytest.mark.parametrize(("flags", "linked"), [([], True), (["--no-cross-module"], False)])
def test_cli_cross_module_flag(tmp_path: Path, flags: list[str], linked: bool) -> None:
    repo = tmp_path / "repo"
    (repo / "lake").mkdir(parents=True)
    (repo / "lake" / "io.py").write_text(
        "def publish(df, name):\n    df.to_parquet(f's3://lake/{name}.parquet')\n", encoding="utf-8"
    )
    (repo / "job.py").write_text(
        "import pandas as pd\nfrom lake.io import publish\npublish(pd.read_csv('in/fills.csv'), 'fills')\n",
        encoding="utf-8",
    )
    out = tmp_path / "out"
    outcome = CliRunner().invoke(app, ["scan", str(repo), "-o", str(out), "-f", "json", "-q", "--no-inference", *flags])
    assert outcome.exit_code == 0, outcome.output
    report = json.loads((out / "lineage.json").read_text(encoding="utf-8"))
    edges = {(f["source"], f["target"]) for f in report["flows"]}
    assert (("file://in/fills.csv", "s3://lake/fills.parquet") in edges) is linked


def test_linked_writes_are_explained_without_guessing(result: ScanResult) -> None:
    linked_target = "s3://quant-lake/prices/2024-01-02.parquet"
    detectors = {f.detector for f in result.graph.flows if f.target.id == linked_target}
    assert detectors == {"s3.upload"}  # a transfer flow, not co-occurrence inference
