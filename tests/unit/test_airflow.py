"""Airflow DAG files: task attribution, dependencies, assets, OpenLineage job hierarchy."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from textwrap import dedent

from lineage_scanner.analysis.code.airflow import Dag, parse_dags
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.models import AccessMode
from lineage_scanner.exporters import ExportContext, get_exporter
from lineage_scanner.pipeline.scanner import Scanner
from lineage_scanner.serialization import graph_from_dict, graph_to_dict
from tests.conftest import AnalyzeCode

DAG_FILE = """
from datetime import datetime

import pandas as pd
from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Asset
from airflow.utils.task_group import TaskGroup

PRICES = Asset("s3://lake/prices/")


def _download():
    df = pd.read_csv("https://vendor.example.com/eod.csv")
    df.to_parquet("s3://lake/prices/eod.parquet")


def helper():
    return pd.read_csv("ref/calendar.csv")


with DAG("eod_prices", start_date=datetime(2024, 1, 1), schedule=[Asset("s3://vendor/drop/")]) as dag:
    download = PythonOperator(task_id="download", python_callable=_download, outlets=[PRICES])

    @task(outlets=[Asset("s3://lake/curated/")], inlets=[PRICES])
    def curate():
        df = pd.read_parquet("s3://lake/prices/eod.parquet")
        df.to_parquet("s3://lake/curated/eod.parquet")

    with TaskGroup("load") as load:
        to_dwh = SQLExecuteQueryOperator(
            task_id="to_dwh",
            sql="INSERT INTO mart.prices SELECT * FROM stage.prices",
        )
        audit = SQLExecuteQueryOperator(task_id="audit", sql="INSERT INTO audit.log SELECT count(*) FROM mart.prices")
        to_dwh >> audit

    notify = PythonOperator(task_id="notify", python_callable=print)
    download >> curate() >> load
    notify << audit
"""


def _dag(source: str) -> Dag:
    (dag,) = parse_dags(ast.parse(dedent(source)))
    return dag


def _upstream(dag: Dag) -> dict[str, tuple[str, ...]]:
    return {task.task_id: task.upstream for task in dag.tasks}


def test_tasks_dependencies_and_groups() -> None:
    dag = _dag(DAG_FILE)
    assert dag.dag_id == "eod_prices"
    assert [r.value for r in dag.schedule] == ["s3://vendor/drop/"]
    assert _upstream(dag) == {
        "download": (),
        "curate": ("download",),
        "load.to_dwh": ("curate",),  # a group stands for its first tasks downstream ...
        "load.audit": ("load.to_dwh",),
        "notify": ("load.audit",),
    }
    download = next(t for t in dag.tasks if t.task_id == "download")
    assert len(download.spans) == 2  # the operator call and the python_callable body
    curate = next(t for t in dag.tasks if t.task_id == "curate")
    assert [r.value for r in curate.inlets] == ["s3://lake/prices/"]
    assert [r.value for r in curate.outlets] == ["s3://lake/curated/"]


def test_accesses_belong_to_their_task(analyze_code: AnalyzeCode) -> None:
    result = analyze_code(dedent(DAG_FILE), path="dags/prices.py")
    owners = {(a.dataset.id, a.mode.value): a.job.name for a in result.accesses}
    assert owners[("https://vendor.example.com/eod.csv", "read")] == "eod_prices.download"
    assert owners[("s3://lake/prices/eod.parquet", "read")] == "eod_prices.curate"
    assert owners[("warehouse://stage.prices", "read")] == "eod_prices.load.to_dwh"
    assert owners[("warehouse://audit.log", "write")] == "eod_prices.load.audit"
    assert owners[("s3://lake/prices", "write")] == "eod_prices.download"  # outlet
    assert owners[("s3://lake/prices", "read")] == "eod_prices.curate"  # inlet
    assert owners[("s3://vendor/drop", "read")] == "eod_prices"  # the DAG's schedule
    assert owners[("file://ref/calendar.csv", "read")] == "dags/prices.py"  # not part of any task
    jobs = {j.name: j for j in result.jobs}
    assert jobs["eod_prices.curate"].parent == "eod_prices"
    assert jobs["eod_prices.curate"].upstream == ("eod_prices.download",)
    assert jobs["eod_prices.curate"].source_path == "dags/prices.py"
    flow = next(f for f in result.flows if f.detector == "airflow.lineage")
    assert (flow.source.id, flow.target.id, flow.job.name) == ("s3://lake/prices", "s3://lake/curated",
                                                               "eod_prices.curate")  # fmt: skip


def test_dag_decorators_taskflow_and_classic_attachment() -> None:
    taskflow = _dag("""
        from airflow.decorators import dag, task

        @dag(dag_id="risk", schedule=None)
        def pipeline():
            @task
            def extract():
                return 1

            @task.virtualenv(task_id="var")
            def compute(frame, scale):
                return frame

            @task
            def publish(value):
                pass

            result = compute(extract(), scale=2)
            publish.override(task_id="publish_eu")(result)
            publish.expand(value=[result])

        pipeline()
    """)
    assert _upstream(taskflow) == {"extract": (), "var": ("extract",), "publish_eu": ("var",), "publish": ("var",)}
    classic = _dag("""
        from airflow import DAG
        from airflow.models.baseoperator import chain, cross_downstream
        from airflow.operators.empty import EmptyOperator

        dag = DAG(dag_id="classic")
        a = EmptyOperator(task_id="a", dag=dag)
        b = EmptyOperator(task_id="b", dag=dag)
        c = EmptyOperator(task_id="c", dag=dag)
        d = EmptyOperator(task_id="d", dag=dag)
        e = EmptyOperator(task_id="e", dag=dag)
        chain(a, [b, c], [d, e])
        a.set_downstream(e)
        unrelated = EmptyOperator(task_id="other")
    """)
    assert _upstream(classic) == {"a": (), "b": ("a",), "c": ("a",), "d": ("b",), "e": ("a", "c")}
    (asset,) = parse_dags(ast.parse(dedent('''
        from airflow.sdk import Asset, asset

        @asset(schedule=[Asset("s3://raw/eod/")], uri="s3://curated/eod/")
        def curated_eod():
            pass
    ''')))  # fmt: skip
    assert (asset.dag_id, asset.tasks[0].task_id, asset.tasks[0].outlets[0].value) == (
        "curated_eod", "curated_eod", "s3://curated/eod/")  # fmt: skip
    assert not parse_dags(ast.parse("x = 1 >> 2\n"))
    (merged,) = parse_dags(ast.parse(dedent('''
        from airflow import DAG
        from airflow.operators.empty import EmptyOperator

        dag = DAG("split")
        first = EmptyOperator(task_id="first", dag=dag)
        with dag:
            second = EmptyOperator(task_id="second")
        first >> second
    ''')))  # fmt: skip
    assert (merged.dag_id, len(merged.spans), _upstream(merged)) == ("split", 2, {"first": (), "second": ("first",)})


def test_tasks_in_reports_and_openlineage(tmp_path: Path) -> None:
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags" / "prices.py").write_text(dedent(DAG_FILE), encoding="utf-8")
    graph = Scanner(ScanConfig(load_plugins=False)).scan(tmp_path).graph
    inferred = {(f.source.id, f.target.id, f.job.name) for f in graph.flows if f.detector.startswith("infer")}
    assert inferred == {("https://vendor.example.com/eod.csv", "s3://lake/prices", "eod_prices.download")}
    restored = graph_from_dict(graph_to_dict(graph))
    job = next(j for j in restored.jobs.values() if j.name == "eod_prices.load.to_dwh")
    assert (job.parent, job.upstream, job.path) == ("eod_prices", ("eod_prices.curate",), "dags/prices.py")
    context = ExportContext(root="/repo", project="test", generated_at="2026-01-01T00:00:00+00:00")
    events = {
        e["job"]["name"]: e for e in map(json.loads, get_exporter("openlineage").render(graph, context).splitlines())
    }
    curate = events["eod_prices.curate"]
    assert curate["job"]["facets"]["sourceCodeLocation"]["path"] == "dags/prices.py"
    namespace = curate["job"]["namespace"]
    assert curate["run"]["facets"]["parent"]["job"] == {"namespace": namespace, "name": "eod_prices"}
    assert curate["run"]["facets"]["parent"]["run"]["runId"] == events["eod_prices"]["run"]["runId"]
    dependencies = curate["run"]["facets"]["jobDependencies"]
    assert [d["job"]["name"] for d in dependencies["upstream"]] == ["eod_prices.download"]
    assert [d["job"]["name"] for d in dependencies["downstream"]] == ["eod_prices.load.to_dwh"]
    assert dependencies["upstream"][0]["sequence_trigger_rule"] == "FINISH_TO_START"
    assert "facets" not in events["eod_prices"]["run"]  # the DAG itself has neither parent nor dependencies
    assert events["eod_prices"]["job"]["facets"]["jobType"]["jobType"] == "DAG"
    assert curate["job"]["facets"]["jobType"]["jobType"] == "TASK"
    assert all(a.mode is not AccessMode.WRITE or a.job.name != "eod_prices" for a in graph.accesses)


def test_dag_without_own_io_still_parents_its_tasks(tmp_path: Path) -> None:
    (tmp_path / "daily.py").write_text(
        dedent("""
            import pandas as pd
            from airflow.decorators import dag, task

            @dag(schedule=None)
            def daily():
                @task
                def refresh():
                    pd.read_csv("ref/instruments.csv").to_parquet("s3://lake/instruments.parquet")

                refresh()

            daily()
        """),
        encoding="utf-8",
    )
    graph = Scanner(ScanConfig(load_plugins=False)).scan(tmp_path).graph
    rendered = get_exporter("openlineage").render(graph, ExportContext(generated_at="2026-01-01T00:00:00+00:00"))
    events = {e["job"]["name"]: e for e in map(json.loads, rendered.splitlines())}
    assert set(events) == {"daily", "daily.refresh"}  # the file job has nothing left of its own
    assert (events["daily"]["inputs"], events["daily"]["outputs"]) == ([], [])
    assert events["daily.refresh"]["run"]["facets"]["parent"]["run"]["runId"] == events["daily"]["run"]["runId"]


FACTORIES = """
from airflow import DAG
from airflow.operators.python import PythonOperator

TABLES = {"prices": "vendor.prices", "trades": "oms.trades"}
REGIONS = ["eu", "us"]


def load(table):
    import pandas as pd
    pd.read_sql(f"select * from {table}", "postgresql://db/oms").to_parquet("s3://lake/out.parquet")


for name, source in TABLES.items():
    with DAG(f"ingest_{name}") as dag:
        extract = PythonOperator(task_id=f"extract_{name}", python_callable=load, op_kwargs={"table": source})
        check = PythonOperator(task_id="check_" + name.upper(), python_callable=load)
        extract >> check
    globals()[dag.dag_id] = dag


def make_report(region, kind="daily"):
    dag = DAG(dag_id="report_{}_{}".format(region, kind))
    PythonOperator(task_id="render_%s" % region, python_callable=load, dag=dag)
    return dag


for region in REGIONS:
    globals()[f"report_{region}"] = make_report(region)
weekly = make_report("apac", kind="weekly")
unknown = make_report(open("regions.txt").read())
"""


def test_dag_factories_and_loops_are_unrolled(analyze_code: AnalyzeCode) -> None:
    dags = {dag.dag_id: dag for dag in parse_dags(ast.parse(FACTORIES))}
    assert set(dags) == {"ingest_prices", "ingest_trades", "report_eu_daily", "report_us_daily", "report_apac_weekly"}
    assert _upstream(dags["ingest_trades"]) == {"extract_trades": (), "check_TRADES": ("extract_trades",)}
    assert _upstream(dags["report_apac_weekly"]) == {"render_apac": ()}
    result = analyze_code(FACTORIES, path="dags/factory.py")
    owners = {a.job.name for a in result.accesses if a.dataset.id == "s3://lake/out.parquet"}
    assert {"ingest_prices.extract_prices", "ingest_trades.check_TRADES", "report_us_daily.render_us"} <= owners


def test_dag_factory_yaml(tmp_path: Path) -> None:
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags" / "etl.yml").write_text(
        dedent("""
        default:
          default_args: {owner: data}
        eod:
          task_groups: [{group_name: load}]
          tasks:
            - task_id: stage
              operator: airflow.providers.amazon.aws.transfers.s3_to_redshift.S3ToRedshiftOperator
              s3_bucket: drop
              s3_key: eod/prices.csv
              schema: staging
              table: prices
            - task_id: publish
              operator: airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator
              sql: "INSERT INTO mart.prices SELECT * FROM staging.prices"
              task_group_name: load
              dependencies: [stage]
            - task_id: archive
              operator: airflow.operators.bash.BashOperator
              bash_command: "aws s3 cp s3://drop/eod/prices.csv s3://archive/prices.csv"
              dependencies: [load]
        legacy:
          tasks:
            first: {operator: airflow.operators.bash.BashOperator, bash_command: "echo 1"}
            second: {operator: airflow.operators.bash.BashOperator, bash_command: "echo 2", dependencies: [first]}
    """)
    )
    graph = Scanner(ScanConfig(load_plugins=False, workers=1)).scan(tmp_path).graph
    jobs = {job.name: job for job in graph.jobs.values()}
    assert jobs["eod.load.publish"].upstream == ("eod.stage",)
    assert jobs["eod.archive"].upstream == ("eod.load.publish",)
    assert jobs["legacy.second"].upstream == ("legacy.first",)
    owners = {(f.source.id, f.target.id): f.job.name for f in graph.flows}
    assert owners == {
        ("s3://drop/eod/prices.csv", "redshift://staging.prices"): "eod.stage",
        ("warehouse://staging.prices", "warehouse://mart.prices"): "eod.load.publish",
        ("s3://drop/eod/prices.csv", "s3://archive/prices.csv"): "eod.archive",
    }
