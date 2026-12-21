"""Dagster assets and jobs, Prefect flows: workflow jobs, ordering, declared assets and attributed code."""

from __future__ import annotations

import ast
from textwrap import dedent

from lineage_scanner.analysis.code.dagster import parse_definitions
from lineage_scanner.analysis.code.prefect import parse_flows
from lineage_scanner.domain.models import ExtractionResult
from tests.conftest import AnalyzeCode

DAGSTER = dedent("""
    import dagster as dg
    import pandas as pd
    from dagster import AssetExecutionContext, AssetIn, AssetKey, AssetOut, AssetSpec, asset, job, multi_asset, op

    raw_vendor = AssetSpec("vendor/prices")


    @asset(key_prefix="raw", group_name="ingest")
    def prices(context: AssetExecutionContext) -> pd.DataFrame:
        return pd.read_csv("s3://vendor-drop/eod/prices.csv")


    @asset(group_name="ingest", ins={"src": AssetIn(key=["raw", "prices"])}, deps=[AssetKey(["vendor", "prices"])])
    def clean_prices(src: pd.DataFrame, database: dg.DuckDBResource) -> pd.DataFrame:
        frame = src.dropna()
        frame.to_parquet("s3://lake/clean/prices.parquet")
        return frame


    @dg.asset(deps=[clean_prices, "calendar"])
    def returns() -> None:
        pd.read_parquet("s3://lake/clean/prices.parquet").pct_change().to_parquet("s3://lake/returns.parquet")


    @multi_asset(outs={"long": AssetOut(key_prefix="signals"), "short": AssetOut()},
                 specs=[AssetSpec("risk/limits", deps=["returns"])])
    def signals(returns):
        pass


    @op
    def extract():
        return pd.read_sql("select * from oms.fills", "postgresql://db/oms")


    @op(name="enrich")
    def add_fx(fills):
        return fills


    @op
    def publish(frame, reference):
        frame.to_csv("s3://reports/fills.csv")


    @job
    def fills_report():
        fills = extract()
        publish(add_fx(fills), extract.alias("reference")())
""")

PREFECT = dedent("""
    import pandas as pd
    from prefect import flow, task


    @task(name="extract-prices", retries=3)
    def extract(day):
        return pd.read_csv(f"https://api.vendor.io/eod/{day}")


    @task
    def validate(frame):
        return frame


    @task
    def load(frame):
        frame.to_parquet("s3://lake/prices.parquet")


    @task
    def notify():
        pass


    @flow(log_prints=True)
    def daily_prices(day: str):
        raw = extract.submit(day)
        checked = validate.with_options(name="check")(raw.result())
        stored = load.map([checked])
        notify(wait_for=[stored])
        print("done")


    @flow(name="backfill")
    def backfill_flow():
        for day in ["2024-01-02", "2024-01-03"]:
            load(extract(day))
""")


def _upstream(dags: tuple, name: str) -> dict[str, tuple[str, ...]]:  # type: ignore[type-arg]
    dag = next(d for d in dags if d.dag_id == name)
    return {task.task_id: task.upstream for task in dag.tasks}


def _owners(result: ExtractionResult, dataset: str) -> set[str]:
    return {a.job.name for a in result.accesses if a.dataset.id == dataset}


def test_dagster_assets_and_jobs() -> None:
    dags = parse_definitions(ast.parse(DAGSTER))
    assert {d.dag_id for d in dags} == {"ingest", "default", "fills_report"}
    assert _upstream(dags, "ingest") == {"raw/prices": (), "clean_prices": ("raw/prices",)}
    assert _upstream(dags, "fills_report") == {"extract": (), "enrich": ("extract",), "reference": (),
                                               "publish": ("enrich", "reference")}  # fmt: skip
    default = {task.task_id: task for task in next(d for d in dags if d.dag_id == "default").tasks}
    assert {ref.value for ref in default["returns"].inlets} == {"clean_prices", "calendar"}
    assert {ref.value for ref in default["signals/long"].outlets} == {"signals/long", "short", "risk/limits"}
    assert {ref.value for ref in default["signals/long"].inlets} == {"returns"}


def test_dagster_lineage_through_assets(analyze_code: AnalyzeCode) -> None:
    result = analyze_code(DAGSTER, path="defs/assets.py")
    flows = {(f.source.id, f.target.id) for f in result.flows}
    assert {
        ("dagster://raw/prices", "dagster://clean_prices"),
        ("dagster://vendor/prices", "dagster://clean_prices"),
        ("dagster://clean_prices", "dagster://returns"),
    } <= flows
    assert _owners(result, "s3://vendor-drop/eod/prices.csv") == {"ingest.raw/prices"}
    assert _owners(result, "s3://lake/clean/prices.parquet") == {"ingest.clean_prices", "default.returns"}
    assert _owners(result, "s3://reports/fills.csv") == {"fills_report.publish"}
    jobs = {job.name: job for job in result.jobs}
    assert jobs["ingest.clean_prices"].parent == "ingest"
    assert jobs["ingest.clean_prices"].upstream == ("ingest.raw/prices",)
    detectors = {a.detector for a in result.accesses if a.dataset.namespace == "dagster"}
    assert detectors == {"dagster.inlet", "dagster.outlet"}


def test_prefect_flows(analyze_code: AnalyzeCode) -> None:
    flows = parse_flows(ast.parse(PREFECT))
    assert _upstream(flows, "daily-prices") == {"extract-prices": (), "check": ("extract-prices",),
                                                "load": ("check",), "notify": ("load",)}  # fmt: skip
    assert _upstream(flows, "backfill") == {"extract-prices": (), "load": ("extract-prices",)}
    result = analyze_code(PREFECT, path="flows/prices.py")
    assert _owners(result, "s3://lake/prices.parquet") == {"daily-prices.load", "backfill.load"}
    assert _owners(result, "https://api.vendor.io/eod/{day}") >= {"daily-prices.extract-prices"}
    jobs = {job.name: job for job in result.jobs}
    assert jobs["daily-prices.notify"].upstream == ("daily-prices.load",)
    assert jobs["daily-prices"].parent == ""


def test_modules_without_workflows_are_untouched(analyze_code: AnalyzeCode) -> None:
    result = analyze_code("import pandas as pd\n# prefect and dagster are mentioned only\npd.read_csv('a.csv')\n")
    assert {job.name for job in result.jobs} == {"snippet"}


def test_an_asset_whose_key_is_not_known_statically_is_named_after_its_function() -> None:
    source = """
        from dagster import asset
        from project.keys import ARCHIVE_KEY

        @asset(key=ARCHIVE_KEY)
        def archive(): ...

        @asset(deps=[ARCHIVE_KEY])
        def report(raw): ...

        @asset
        def raw(): ...
    """
    dags = parse_definitions(ast.parse(dedent(source)))
    assert _upstream(dags, "default") == {"archive": (), "report": ("raw",), "raw": ()}
