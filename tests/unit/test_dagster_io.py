"""Dagster IO managers: asset outputs, storage naming, code locations, deployments, extraction and the cache."""

from __future__ import annotations

import ast
import pickle
from pathlib import Path
from textwrap import dedent

import pytest

from lineage_scanner.analysis.code.dagster import AssetOutput, asset_outputs
from lineage_scanner.analysis.code.dagster_io import DagsterIndex
from lineage_scanner.cache import Recorder, verify
from lineage_scanner.cache.trace import TracedDagster
from lineage_scanner.config import ScanConfig
from lineage_scanner.facts import RepositoryFacts
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

ASSETS = """
    import pandas as pd
    from dagster import AssetIn, AssetOut, MaterializeResult, Output, SourceAsset, asset, multi_asset

    ticks = SourceAsset(key=["vendor", "ticks"], io_manager_key="warehouse")


    @asset(key_prefix="curated", group_name="research", ins={"ticks": AssetIn(key=["vendor", "ticks"])})
    def daily_prices(ticks: pd.DataFrame) -> pd.DataFrame:
        return pd.read_parquet("s3://quant-lake/prices/latest.parquet")


    @asset(group_name="research", ins={"prices": AssetIn(key=["curated", "daily_prices"])},
           io_manager_key="warehouse", metadata={"schema": "signals"})
    def momentum(prices: pd.DataFrame) -> pd.DataFrame:
        return prices.pct_change(20)


    @asset(group_name="research", deps=[momentum])
    def report() -> MaterializeResult:
        return MaterializeResult(metadata={"rows": 1})


    @asset(group_name="research")
    def refreshed() -> None:
        pd.DataFrame().to_csv("out/refreshed.csv")


    @multi_asset(outs={"a": AssetOut(key_prefix="mart"), "b": AssetOut(io_manager_key="lake")})
    def split(momentum):
        yield Output(1, "a")
        yield Output(2, "b")
"""
RESOURCES = """
    import os

    from dagster import EnvVar
    from dagster_aws.s3 import S3PickleIOManager, S3Resource
    from dagster_polars import PolarsParquetIOManager
    from dagster_snowflake_pandas import SnowflakePandasIOManager

    BUCKET = os.getenv("LAKE_BUCKET", "quant-lake")
    RESOURCES = {
        "prod": {
            "io_manager": S3PickleIOManager(s3_resource=S3Resource(), s3_bucket=BUCKET),
            "warehouse": SnowflakePandasIOManager(database="ANALYTICS", account=EnvVar("SF_ACCOUNT"), user="u"),
        },
        "local": {
            "io_manager": S3PickleIOManager(s3_resource=S3Resource(), s3_bucket="dev-lake", s3_prefix="tmp"),
            "warehouse": SnowflakePandasIOManager(database="DEV", schema="sandbox", account="a", user="u"),
        },
    }
    LAKE = PolarsParquetIOManager(base_dir=f"gs://{BUCKET}/polars")
"""
DEFINITIONS = """
    import os

    from dagster import Definitions, load_assets_from_package_module

    from proj import assets
    from proj.resources import LAKE, RESOURCES

    defs = Definitions(
        assets=load_assets_from_package_module(assets),
        resources={**RESOURCES[os.getenv("DAGSTER_DEPLOYMENT", "local")], "lake": LAKE},
    )
"""
PROJECT = {
    "proj/__init__.py": "",
    "proj/assets/__init__.py": "",
    "proj/assets/prices.py": ASSETS,
    "proj/resources.py": RESOURCES,
    "proj/definitions.py": DEFINITIONS,
    "tests/test_prices.py": """
        from dagster import Definitions, FilesystemIOManager
        from proj.assets.prices import daily_prices

        defs = Definitions(assets=[daily_prices], resources={"io_manager": FilesystemIOManager(base_dir="/tmp/t")})
    """,
}


def _write(root: Path, files: dict[str, str]) -> None:
    for relative, source in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")


def _index(files: dict[str, str]) -> DagsterIndex:
    index = DagsterIndex.build([(path, dedent(text)) for path, text in files.items()])
    assert index is not None
    return index


def _stored(index: DagsterIndex, key: str, path: str = "") -> set[tuple[str, tuple[str, ...]]]:
    return {(s.dataset.id, s.variants) for s in index.storage(key, path)}


def _scan(root: Path, **config: object) -> ScanResult:
    return Scanner(ScanConfig(load_plugins=False, **config)).scan(root)  # type: ignore[arg-type]


def _edges(result: ScanResult) -> set[tuple[str, str]]:
    return {(f.source.id, f.target.id) for f in result.graph.flows}


# ---------------------------------------------------------------------- asset outputs
def test_asset_outputs_name_their_io_manager_schema_and_whether_they_store_a_value() -> None:
    outputs = {o.key: o for o in asset_outputs(ast.parse(dedent(ASSETS)))}
    assert set(outputs) == {"vendor/ticks", "curated/daily_prices", "momentum", "report", "refreshed", "mart/a", "b"}
    assert (outputs["momentum"].io_manager_key, outputs["momentum"].schema) == ("warehouse", "signals")
    assert outputs["vendor/ticks"].io_manager_key == "warehouse"
    assert outputs["b"].io_manager_key == "lake"
    stored = {key for key, output in outputs.items() if output.stored}
    assert stored == {"vendor/ticks", "curated/daily_prices", "momentum", "mart/a", "b"}  # not MaterializeResult / None


def test_spec_outputs_and_inline_io_managers() -> None:
    source = """
        from dagster import AssetSpec, FilesystemIOManager, asset, multi_asset

        @multi_asset(specs=[AssetSpec("x"), AssetSpec(["y", "z"])])
        def external():
            return None

        @asset(io_manager_def=FilesystemIOManager(base_dir="/data"))
        def local():
            return 1
    """
    outputs = {o.key: o for o in asset_outputs(ast.parse(dedent(source)))}
    assert outputs["x"] == AssetOutput("x", stored=False)
    assert not outputs["y/z"].stored
    assert outputs["local"].io_manager is not None
    assert _stored(_index({"a.py": source}), "local") == {("file:///data/local", ())}


# ---------------------------------------------------------------------- IO managers
@pytest.mark.parametrize(
    ("manager", "key", "metadata", "expected"),
    [
        ('S3PickleIOManager(s3_resource=S3Resource(), s3_bucket="lake")', "a/b", "", "s3://lake/dagster/a/b"),
        ('S3PickleIOManager(s3_bucket="lake", s3_prefix="")', "a", "", "s3://lake/a"),
        ('s3_pickle_io_manager.configured({"s3_bucket": "lake", "s3_prefix": "p"})', "a", "", "s3://lake/p/a"),
        ('GCSPickleIOManager(gcs=GCSResource(), gcs_bucket="lake")', "a", "", "gs://lake/dagster/a"),
        (
            'ADLS2PickleIOManager(adls2=ADLS2Resource(storage_account="acct"), adls2_file_system="fs")',
            "a",
            "",
            "abfss://fs@acct.dfs.core.windows.net/dagster/a",
        ),
        ('FilesystemIOManager(base_dir="data/dagster")', "a/b", "", "file://data/dagster/a/b"),
        ('fs_io_manager.configured({"base_dir": "/srv"})', "a", "", "file:///srv/a"),
        ("FilesystemIOManager()", "a", "", "file://${DAGSTER_HOME}/storage/a"),
        ('PolarsParquetIOManager(base_dir="s3://lake/pl")', "a/b", "", "s3://lake/pl/a/b.parquet"),
        ('SnowflakePandasIOManager(database="DB", account=EnvVar("A"))', "mart/t", "", "snowflake://db.mart.t"),
        ('SnowflakePandasIOManager(database="DB", schema="S")', "mart/t", "", "snowflake://db.s.t"),
        ('SnowflakePandasIOManager(database="DB", schema="S")', "mart/t", "m", "snowflake://db.m.t"),
        ('SnowflakePandasIOManager(database="DB")', "t", "", "snowflake://db.public.t"),
        ('snowflake_pandas_io_manager.configured({"database": "DB"})', "s/t", "", "snowflake://db.s.t"),
        ('BigQueryPandasIOManager(project=EnvVar("GCP_PROJECT"), dataset="ds")', "t", "", "bigquery://ds.t"),
        ('DuckDBPandasIOManager(database="lake.duckdb")', "raw/t", "", "duckdb://raw.t"),
        ('DeltaLakePandasIOManager(root_uri="s3://lake/delta")', "raw/t", "", "s3://lake/delta/raw/t"),
        ('PyArrowIcebergIOManager(name="cat", config={}, namespace="ns")', "raw/t", "", "iceberg://ns.t"),
        ('S3PickleIOManager(s3_bucket=os.environ["BUCKET"])', "a", "", "s3://${BUCKET}/dagster/a"),
        ("S3PickleIOManager(s3_bucket=settings.bucket)", "a", "", "s3://{settings.bucket}/dagster/a"),
    ],
)
def test_io_managers_name_the_place_they_store_an_asset(manager: str, key: str, metadata: str, expected: str) -> None:
    parts = ", ".join(f'"{p}"' for p in key.split("/"))
    schema = f', metadata={{"schema": "{metadata}"}}' if metadata else ""
    source = f"""
        import os
        from dagster import Definitions, EnvVar, asset

        @asset(key=[{parts}]{schema})
        def a():
            return 1

        defs = Definitions(assets=[a], resources={{"io_manager": {manager}}})
    """
    assert _stored(_index({"defs.py": source}), key) == {(expected, ())}


def test_project_subclasses_of_io_managers() -> None:
    source = """
        from dagster import Definitions, UPathIOManager, asset
        from dagster_snowflake import SnowflakeIOManager
        from upath import UPath

        class ParquetIOManager(UPathIOManager):
            extension: str = ".parquet"

        class WarehouseIOManager(SnowflakeIOManager):
            pass

        class OpaqueIOManager(ConfigurableIOManager):
            root: str

        @asset(io_manager_key="files")
        def a():
            return 1

        @asset(io_manager_key="tables", key_prefix="mart")
        def b():
            return 1

        @asset(io_manager_key="opaque")
        def c():
            return 1

        @asset(io_manager_key="unbased")
        def d():
            return 1

        defs = Definitions(assets=[a, b, c, d], resources={
            "files": ParquetIOManager(base_path=UPath("gs://lake", "px")),
            "tables": WarehouseIOManager(database="DB"),
            "opaque": OpaqueIOManager(root="/x"),
            "unbased": ParquetIOManager(),
        })
    """
    index = _index({"defs.py": source})
    assert _stored(index, "a") == {("gs://lake/px/a.parquet", ())}
    assert _stored(index, "mart/b") == {("snowflake://db.mart.b", ())}
    assert _stored(index, "c") == _stored(index, "d") == set()


def test_project_classes_shadow_dagster_names_and_are_followed_through_imports() -> None:
    files = {
        "shared/io.py": """
            import dagster as dg
            from dagster_aws.s3 import S3PickleIOManager

            class DuckDBPandasIOManager(dg.ConfigurableIOManager):  # the project's own, named like Dagster's
                database: str

                def handle_output(self, context, obj): ...

            class LakeIOManager(S3PickleIOManager):
                pass
        """,
        "tenant/definitions.py": """
            from dagster import Definitions, asset
            from shared import io
            from shared.io import DuckDBPandasIOManager, LakeIOManager as Lake

            @asset(io_manager_key="tables")
            def t():
                return 1

            @asset(io_manager_key="lake")
            def l():
                return 1

            @asset(io_manager_key="qualified")
            def q():
                return 1

            defs = Definitions(assets=[t, l, q], resources={
                "tables": DuckDBPandasIOManager(database="t.duckdb"),
                "lake": Lake(s3_bucket="tenant-lake"),
                "qualified": io.LakeIOManager(s3_bucket="q"),
            })
        """,
    }
    index = _index(files)
    assert _stored(index, "t") == set()  # its own handle_output: where it writes is code
    assert _stored(index, "l") == {("s3://tenant-lake/dagster/l", ())}
    assert _stored(index, "q") == {("s3://q/dagster/q", ())}


# ---------------------------------------------------------------------- code locations
def test_resources_bound_in_another_module_and_environment_choices() -> None:
    index = _index(PROJECT)
    assert _stored(index, "curated/daily_prices") == {
        ("s3://quant-lake/dagster/curated/daily_prices", ("prod",)),  # os.getenv default names the bucket
        ("s3://dev-lake/tmp/curated/daily_prices", ("local",)),  # ... but every deployment can be selected
    }
    assert _stored(index, "momentum") == {
        ("snowflake://analytics.signals.momentum", ("prod",)),
        ("snowflake://dev.signals.momentum", ("local",)),
    }
    assert _stored(index, "vendor/ticks") == {
        ("snowflake://analytics.vendor.ticks", ("prod",)),
        ("snowflake://dev.sandbox.ticks", ("local",)),  # the configured schema wins over the key prefix
    }
    assert _stored(index, "b") == {("gs://quant-lake/polars/b.parquet", ())}  # the same in every deployment
    assert _stored(index, "report") == _stored(index, "refreshed") == set()
    assert _stored(index, "missing") == set()


def test_nearest_binding_per_resource_key_and_files_that_bind_nothing() -> None:
    asset = """
        from dagster import asset

        @asset(io_manager_key="warehouse")
        def t():
            return 1

        @asset
        def f():
            return 1
    """
    files = {
        "definitions.py": """
            from dagster import Definitions, FilesystemIOManager
            defs = Definitions(resources={"io_manager": FilesystemIOManager(base_dir="/root")})
        """,
        "team/defs/resources.py": """
            import dagster as dg

            @dg.definitions
            def resources():
                return dg.Definitions(resources={"warehouse": dg.DuckDBPandasIOManager(database="w.duckdb")})
        """,
        "team/defs/assets.py": asset,
        "elsewhere/assets.py": asset,
        "team/tests/test_assets.py": """
            from dagster import Definitions, FilesystemIOManager
            defs = Definitions(resources={"io_manager": FilesystemIOManager(base_dir="/tmp")})
        """,
    }
    index = _index(files)
    assert _stored(index, "t", "team/defs/assets.py") == {("duckdb://public.t", ())}
    assert _stored(index, "t", "elsewhere/assets.py") == set()  # its code location binds no warehouse
    assert _stored(index, "f", "team/defs/assets.py") == {("file:///root/f", ())}
    lone = _index({"assets.py": asset})  # the implicit default IO manager is not assumed
    assert _stored(lone, "f") == set()


def test_an_importing_definitions_file_covers_modules_outside_its_directory() -> None:
    files = {
        "pipelines/assets.py": "from dagster import asset\n\n@asset\ndef prices():\n    return 1\n",
        "orchestration/definitions.py": """
            from dagster import Definitions, GCSPickleIOManager
            from pipelines.assets import prices
            from settings import BUCKET

            defs = Definitions(assets=[prices], resources={"io_manager": GCSPickleIOManager(gcs_bucket=BUCKET)})
        """,
    }
    reads = {"settings.py": "BUCKET = 'px-lake'\n"}
    index = DagsterIndex.build([(p, dedent(t)) for p, t in files.items()], [*files, "settings.py"], reads.get)
    assert index is not None
    assert _stored(index, "prices") == {("gs://px-lake/dagster/prices", ())}


def test_resource_expressions_are_evaluated_statically() -> None:
    files = {
        "proj/settings.py": "BUCKET = 'px' + '-lake'\nPREFIXES = ['a', 'b']\n",
        "proj/defs.py": """
            import os
            from dagster import Definitions, FilesystemIOManager, S3PickleIOManager, asset, with_resources
            from proj import settings

            CHOSEN = {"prod": {"io_manager": FilesystemIOManager(base_dir="/prod")}, "dev": {}}

            @asset(io_manager_key="either")
            def e():
                return 1

            @asset(io_manager_key="mixed")
            def m():
                return 1

            @asset(io_manager_key="named")
            def n():
                return 1

            @asset
            def p():
                return 1

            assets = with_resources([e, m, n], {
                "either": S3PickleIOManager(s3_bucket="a" if os.getenv("PROD") else "b"),
                "mixed": S3PickleIOManager(s3_bucket=settings.BUCKET, s3_prefix=settings.PREFIXES[1]),
                "named": S3PickleIOManager(**dict(s3_bucket="x")).configure_at_launch(),
            })
            defs = Definitions(resources={**CHOSEN["prod"]})
            other = Definitions(resources={"either": S3PickleIOManager(s3_bucket=os.getenv("B") or "c")})
        """,
        "proj/broken.py": "import dagster\ndef (:\n",
    }
    index = _index(files)
    assert len(index) == 4
    assert _stored(index, "e") == {(f"s3://{b}/dagster/e", ()) for b in "abc"}  # conditionals: both branches
    assert _stored(index, "m") == {("s3://px-lake/b/m", ())}  # attributes of an imported project module
    assert _stored(index, "n") == {("s3://x/dagster/n", ())}  # keyword unpacking, configured further at launch
    assert _stored(index, "p") == {("file:///prod/p", ())}  # a literal selector picks its entry


def test_index_survives_pickling_and_answers_the_closest_definition() -> None:
    asset = "from dagster import asset\n\n@asset\ndef t():\n    return 1\n"
    files = {
        "a/assets.py": asset,
        "a/defs.py": 'from dagster import *\nDefinitions(resources={"io_manager": FilesystemIOManager(base_dir="/a")})',
        "b/assets.py": asset,
        "b/defs.py": 'from dagster import *\nDefinitions(resources={"io_manager": FilesystemIOManager(base_dir="/b")})',
    }
    index = pickle.loads(pickle.dumps(_index(files)))
    assert _stored(index, "t", "a/jobs.py") == {("file:///a/t", ())}
    assert _stored(index, "t", "b/x/jobs.py") == {("file:///b/t", ())}
    assert _stored(index, "t", "c/jobs.py") == set()  # equally close to both


# ---------------------------------------------------------------------- extraction
def test_scan_names_assets_where_they_are_stored_and_keeps_deployments_apart(tmp_path: Path) -> None:
    _write(tmp_path, PROJECT)
    result = _scan(tmp_path)
    edges = _edges(result)
    assert ("s3://quant-lake/dagster/curated/daily_prices", "snowflake://analytics.signals.momentum") in edges
    assert ("s3://dev-lake/tmp/curated/daily_prices", "snowflake://dev.signals.momentum") in edges
    assert ("s3://dev-lake/tmp/curated/daily_prices", "snowflake://analytics.signals.momentum") not in edges
    assert ("snowflake://dev.signals.momentum", "gs://quant-lake/polars/b.parquet") in edges  # every deployment
    assert ("snowflake://analytics.signals.momentum", "dagster://report") in edges  # deps read the stored asset
    assert ("snowflake://dev.sandbox.ticks", "s3://dev-lake/tmp/curated/daily_prices") in edges
    (write,) = [a for a in result.graph.accesses
                if a.dataset.id == "snowflake://analytics.signals.momentum" and a.mode.value == "write"]  # fmt: skip
    assert dict(write.attributes) == {
        "asset_key": "momentum", "dag": "research", "deployment": "prod", "io_manager": "SnowflakePandasIOManager",
        "io_manager_key": "warehouse",
    }  # fmt: skip
    assert write.job.name == "research.momentum"
    assert not any(d.startswith("file:///tmp/t") for d in result.graph.datasets)  # the test file binds nothing


def test_without_the_index_assets_stay_logical(tmp_path: Path) -> None:
    _write(tmp_path, {"assets.py": ASSETS})
    edges = _edges(_scan(tmp_path))
    assert ("dagster://curated/daily_prices", "dagster://momentum") in edges
    assert len(DagsterIndex.build([])) == 0  # a repository without Dagster has an empty index, not none


# ---------------------------------------------------------------------- cache
def test_traces_record_storage_and_a_new_io_manager_reextracts_the_assets(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, PROJECT)
    first = _scan(root, cache=True, cache_dir=cache)
    assert first.cache is not None
    _write(root, {"proj/resources.py": RESOURCES.replace('"dev-lake"', '"sandbox-lake"')})
    second = _scan(root, cache=True, cache_dir=cache)
    assert second.cache is not None
    assert second.cache.extracted == 2  # resources.py itself and the assets it stores
    assert ("s3://sandbox-lake/tmp/curated/daily_prices", "snowflake://dev.signals.momentum") in _edges(second)
    assert _edges(second) == _edges(_scan(root))

    index = _index(PROJECT)
    recorder = Recorder()
    traced = TracedDagster(index, recorder)
    assert traced.storage("momentum", "proj/assets/prices.py") == index.storage("momentum", "proj/assets/prices.py")
    trace = recorder.take()
    assert [(fact, query) for fact, query, _ in trace] == [("dagster", "momentum\x00proj/assets/prices.py")]
    assert verify(trace, RepositoryFacts(dagster=index))
    changed = _index({**PROJECT, "proj/resources.py": RESOURCES.replace('"DEV"', '"QA"')})
    assert not verify(trace, RepositoryFacts(dagster=changed))
    assert not verify(trace, RepositoryFacts())


def test_the_index_is_cached_until_a_python_file_changes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, PROJECT)
    first = _edges(_scan(root, cache=True, cache_dir=cache))
    original, built = DagsterIndex.build, []
    monkeypatch.setattr(DagsterIndex, "build", staticmethod(lambda *args: built.append(args) or original(*args)))
    assert _edges(_scan(root, cache=True, cache_dir=cache)) == first
    assert built == []  # reused from the cache
    _write(root, {"proj/util.py": "LIMIT = 3\n"})  # any Python file may configure a code location
    assert _edges(_scan(root, cache=True, cache_dir=cache)) == first
    assert len(built) == 1
