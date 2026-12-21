"""Incremental scans: codec, dependency traces, store and selective invalidation through the real pipeline."""

from __future__ import annotations

import json
import zlib
from pathlib import Path
from textwrap import dedent

import pytest
from typer.testing import CliRunner

from lineage_scanner.analysis.code.modules import ModuleIndex
from lineage_scanner.analysis.iac.terraform import TerraformIndex
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaCatalog, SchemaOrigin
from lineage_scanner.cache import Recorder, TracedCatalog, TracedModules, TracedTerraform, codec, verify
from lineage_scanner.cache.keys import cache_file, context_fingerprint, default_cache_dir
from lineage_scanner.cache.store import CacheStore, FileRow
from lineage_scanner.cli.app import app
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.linkage import AccessRef, FunctionSummary, ModuleLinkage, ParamRef, SymbolicWrite
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    ColumnMapping,
    Dataset,
    DatasetKind,
    DatasetSchema,
    Diagnostic,
    ExtractionResult,
    Flow,
    Job,
    SchemaField,
    Severity,
    SourceLocation,
    TransformationType,
    freeze_attributes,
)
from lineage_scanner.facts import RepositoryFacts
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

JOB = Job("p", "etl.py", "python")
SRC, DST = Dataset("file", "in.csv", DatasetKind.FILE), Dataset("warehouse", "mart.t", DatasetKind.TABLE)


def _result() -> ExtractionResult:
    write = Access(
        DST,
        AccessMode.WRITE,
        JOB,
        SourceLocation("etl.py", 3, 1),
        "pandas.to_sql",
        0.9,
        "x",
        freeze_attributes({"scope": "f"}),
    )
    columns = (
        ColumnMapping("qty", "qty", TransformationType.AGGREGATION),
        ColumnMapping("", "desk", TransformationType.FILTER),
    )
    summary = FunctionSummary(
        "etl.f",
        ("df",),
        False,
        frozenset({SRC, ParamRef("etl.f", "df"), AccessRef("etl:3", ("etl:9",))}),
        (SymbolicWrite(write, frozenset({ParamRef("etl.f", "df")})),),
    )
    return ExtractionResult(
        path="etl.py",
        language="python",
        jobs=[JOB],
        accesses=[write],
        flows=[Flow(SRC, DST, JOB, SourceLocation("etl.py", 3), "dataflow", 0.9, columns)],
        diagnostics=[Diagnostic(SourceLocation("etl.py"), "note", Severity.INFO, "x")],
        linkage=ModuleLinkage("etl", (summary,), (), (("load", "lake.load"),)),
    )  # fmt: skip


def _scan(root: Path, cache_dir: Path, **config: object) -> ScanResult:
    settings = ScanConfig(load_plugins=False, cache=True, cache_dir=cache_dir, **config)  # type: ignore[arg-type]
    return Scanner(settings).scan(root)


def _write(root: Path, files: dict[str, str]) -> None:
    for relative, source in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")


def _graph(result: ScanResult) -> tuple[object, ...]:
    graph = result.graph
    return (
        sorted(graph.datasets),
        sorted((f.source.id, f.target.id, f.job.id, f.detector, f.confidence, f.columns) for f in graph.flows),
        sorted((a.dataset.id, a.mode, a.location, a.detector, tuple(a.attributes.items())) for a in graph.accesses),
    )


# ------------------------------------------------------------------------- codec
def test_codec_roundtrips_results_with_enums_and_linkage() -> None:
    original = _result()
    restored = codec.loads(codec.dumps(original))
    assert restored == original
    assert type(restored.accesses[0].mode) is AccessMode  # StrEnum members must not degrade to str
    assert restored.flows[0].columns[1].transformation is TransformationType.FILTER
    assert restored.linkage.functions[0].returns == original.linkage.functions[0].returns
    relations = (RelationSchema("raw.t", ("a", "b"), SchemaOrigin.CATALOG, "x", (SchemaField("a", "INT", False),)),)
    assert codec.loads(codec.dumps(relations)) == relations
    assert codec.loads(codec.dumps(relations))[0].origin is SchemaOrigin.CATALOG
    schema = DatasetSchema(Dataset("api", "orders", DatasetKind.API), (SchemaField("id", "uuid", False, True, "Id"),))
    assert codec.loads(codec.dumps(ExtractionResult("a.yaml", "yaml", schemas=[schema]))).schemas == [schema]


@pytest.mark.parametrize(
    "document",
    [
        {"$d": "Popen", "v": ["rm -rf /"]},  # only whitelisted types are ever instantiated
        {"$e": "Signals", "v": 9},
        {"$d": "Dataset", "v": ["too", "many", "fields", "here"]},
        {"$x": 1},
    ],
)
def test_codec_rejects_foreign_payloads(document: object) -> None:
    with pytest.raises(codec.CodecError):
        codec.loads(zlib.compress(json.dumps(document).encode()))
    with pytest.raises(codec.CodecError):
        codec.loads(b"not zlib at all")


def test_codec_refuses_unknown_types() -> None:
    with pytest.raises(codec.CodecError):
        codec.dumps({"a": 1})


# ------------------------------------------------------------------------ traces
def test_traces_verify_against_changed_facts() -> None:
    catalog = SchemaCatalog([RelationSchema("raw.trades", ("sym", "qty"))])
    modules = ModuleIndex(["quant.lake", "jobs.daily"])
    recorder = Recorder()
    assert TracedCatalog(catalog, recorder).lookup("trades") is not None
    assert TracedCatalog(catalog, recorder).lookup("missing") is None
    assert TracedModules(modules, recorder).resolve_callee("lake.save", "jobs.daily") == "quant.lake.save"
    trace = recorder.take()
    assert len(trace) == 3
    assert not recorder.take()
    assert verify(trace, RepositoryFacts(catalog, modules))
    wider = SchemaCatalog([RelationSchema("raw.trades", ("sym", "qty", "px"))])
    assert not verify(trace, RepositoryFacts(wider, modules))
    assert not verify(trace, RepositoryFacts(SchemaCatalog([*catalog, RelationSchema("missing", ("a",))]), modules))
    assert not verify(trace, RepositoryFacts(catalog, ModuleIndex(["jobs.daily", "other.lake"])))
    assert not verify(trace, RepositoryFacts(catalog, None))


def test_terraform_traces_record_symbols_files_and_listings(tmp_path: Path) -> None:
    (tmp_path / "m/schemas").mkdir(parents=True)
    (tmp_path / "m/schemas/a.json").write_text("[]")
    index = TerraformIndex.build(tmp_path, [("m/main.tf", 'variable "env" { default = "dev" }\n')])
    recorder = Recorder()
    symbols = TracedTerraform(index, recorder)
    assert symbols.symbol("m", "var.env") == "dev"
    assert symbols.read("m/schemas/a.json") == "[]"
    assert symbols.files("m/schemas") == ("a.json",)
    trace = recorder.take()
    assert {fact for fact, _, _ in trace} == {"terraform", "file", "listing"}
    assert verify(trace, RepositoryFacts(terraform=index))
    (tmp_path / "m/schemas/a.json").write_text('[{"name": "x"}]')
    assert not verify(trace, RepositoryFacts(terraform=TerraformIndex(str(tmp_path), index.__getstate__()[1])))
    assert not verify(trace, RepositoryFacts())


TERRAFORM = {
    "infra/variables.tf": 'variable "env" { default = "dev" }\n',
    "infra/main.tf": """
        resource "google_bigquery_table" "v" {
          dataset_id = "mart_${var.env}"
          table_id   = "trades_v"
          view {
            query = "SELECT px FROM mart_${var.env}.trades"
          }
        }
    """,
    "infra/storage.tf": 'resource "aws_s3_bucket" "b" { bucket = "raw" }\n',
}


def test_terraform_variables_invalidate_only_the_files_that_use_them(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, TERRAFORM)
    _scan(root, cache)
    _write(root, {"infra/terraform.tfvars": 'env = "prod"\n'})
    result = _scan(root, cache)
    assert result.cache is not None
    assert (result.cache.extracted, result.cache.schemas_reused) == (2, False)  # the tfvars and main.tf
    assert {d for d in result.graph.datasets if "mart_" in d} == {"bigquery://mart_prod.trades",
                                                                    "bigquery://mart_prod.trades_v"}  # fmt: skip
    assert _graph(result) == _graph(Scanner(ScanConfig(load_plugins=False)).scan(root))


# ------------------------------------------------------------------------- store
def test_store_saves_prunes_and_keeps_recent_facts(tmp_path: Path) -> None:
    store = CacheStore(tmp_path / "c.sqlite3")
    rows = [FileRow("a.py", "k1", (("schema", "t", "d"),), b"A"), FileRow("b.py", "k2", (), b"B")]
    store.save(rows, [("schemas", f"s{i}", bytes([i])) for i in range(6)], keep=["a.py", "b.py"])
    assert {p: e.key for p, e in store.files().items()} == {"a.py": "k1", "b.py": "k2"}
    assert store.files()["a.py"].trace == (("schema", "t", "d"),)
    assert store.payloads(["a.py", "zzz"]) == {"a.py": b"A"}
    assert store.fact("schemas", "s5") == bytes([5])
    assert store.fact("schemas", "s0") is None  # only the most recent snapshots are kept
    store.save([], [], keep=["b.py"])
    assert set(store.files()) == {"b.py"}


def test_unreadable_database_degrades_to_empty_cache(tmp_path: Path) -> None:
    path = tmp_path / "c.sqlite3"
    path.write_bytes(b"this is not a database" * 100)
    store = CacheStore(path)
    assert store.files() == {}
    store.save([FileRow("a.py", "k", (), b"A")], [], keep=["a.py"])
    assert set(store.files()) == {"a.py"}


def test_cache_location_and_context() -> None:
    assert cache_file(Path("/c"), Path("/repo/alpha")).name.startswith("alpha-")
    assert default_cache_dir().name in {"lineage-scanner", "Cache"}
    base = ScanConfig(load_plugins=False)
    assert context_fingerprint(base, "p") == context_fingerprint(base.model_copy(update={"workers": 3}), "p")
    assert context_fingerprint(base, "p") != context_fingerprint(
        base.model_copy(update={"include_literals": False}), "p"
    )
    assert context_fingerprint(base, "p") != context_fingerprint(base, "other-project")


# ---------------------------------------------------------------------- pipeline
REPO = {
    "ddl/raw.sql": "CREATE TABLE raw.trades (sym TEXT, qty INT);\nCREATE TABLE raw.fx (ccy TEXT, rate REAL);\n",
    "sql/pos.sql": "INSERT INTO mart.pos SELECT * FROM raw.trades;\n",
    "sql/fx.sql": "INSERT INTO mart.fx SELECT * FROM raw.fx;\n",
    "quant/lake.py": """
        import pandas as pd


        def load_prices():
            return pd.read_csv("data/prices.csv")
    """,
    "jobs/daily.py": "from quant.lake import load_prices\nload_prices().to_parquet('out/px.parquet')\n",
}


def test_warm_scans_reuse_everything_and_match_a_fresh_scan(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, REPO)
    fresh = Scanner(ScanConfig(load_plugins=False)).scan(root)
    cold, warm = _scan(root, cache), _scan(root, cache)
    assert cold.cache is not None and warm.cache is not None
    assert (cold.cache.reused, cold.cache.extracted, cold.cache.schemas_reused) == (0, 5, False)
    assert (warm.cache.reused, warm.cache.extracted, warm.cache.schemas_reused) == (5, 0, True)
    assert _graph(cold) == _graph(warm) == _graph(fresh)
    assert ("file://data/prices.csv", "file://out/px.parquet") in {
        (f.source.id, f.target.id) for f in warm.linked.flows
    }


def test_only_files_depending_on_a_changed_table_are_extracted_again(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, REPO)
    _scan(root, cache)
    _write(root, {"ddl/raw.sql": REPO["ddl/raw.sql"].replace("qty INT", "qty INT, px REAL")})
    result = _scan(root, cache)
    assert result.cache is not None
    assert (result.cache.extracted, result.cache.schemas_reused) == (2, False)  # the DDL and sql/pos.sql only
    (flow,) = result.graph.flows_between("warehouse://raw.trades", "warehouse://mart.pos")
    assert {c.target_column for c in flow.columns} >= {"sym", "qty", "px"}
    assert _graph(result) == _graph(Scanner(ScanConfig(load_plugins=False)).scan(root))


def test_editing_a_helper_relinks_callers_without_extracting_them(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, REPO)
    _scan(root, cache)
    _write(root, {"quant/lake.py": REPO["quant/lake.py"].replace("prices.csv", "prices_v2.csv")})
    result = _scan(root, cache)
    assert result.cache is not None
    assert (result.cache.extracted, result.cache.schemas_reused) == (1, True)
    edges = {(f.source.id, f.target.id) for f in result.linked.flows}
    assert edges == {("file://data/prices_v2.csv", "file://out/px.parquet")}


def test_new_modules_configuration_and_deletions_invalidate_what_they_should(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, REPO)
    _scan(root, cache)
    _write(root, {"lake.py": "def load_prices():\n    return None\n"})  # imports of `quant.lake` are unaffected
    result = _scan(root, cache)
    assert result.cache is not None and result.cache.extracted == 1
    (root / "jobs" / "daily.py").unlink()
    _write(root, {"other/quant/lake.py": "X = 1\n"})  # `quant.lake` still matches `quant/lake.py` exactly
    result = _scan(root, cache)
    assert result.cache is not None and result.cache.extracted == 1
    assert "jobs/daily.py" not in CacheStore(Path(result.cache.path)).files()
    changed = _scan(root, cache, include_literals=False)
    assert changed.cache is not None and changed.cache.reused == 0


def test_dependents_of_module_resolution_are_extracted_again(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    layout = {("src/" + path if path.startswith("quant/") else path): source for path, source in REPO.items()}
    _write(root, layout)
    assert _scan(root, cache).linked.flows  # `quant.lake` resolves to src/quant/lake.py by suffix
    _write(root, {"libs/quant/lake.py": "def load_prices():\n    return None\n"})
    result = _scan(root, cache)
    assert result.cache is not None
    assert result.cache.extracted == 2  # the new module, and jobs/daily.py whose import became ambiguous
    assert not result.linked.flows


def test_cache_inside_the_repository_is_not_scanned(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    _write(root, REPO)
    first, second = _scan(root, root / ".lineage-cache"), _scan(root, root / ".lineage-cache")
    assert len(first.files) == len(second.files) == 5
    assert second.cache is not None and second.cache.extracted == 0


def test_worker_processes_record_traces(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, {**REPO, **{f"noise/n{i}.sql": f"INSERT INTO t{i} SELECT * FROM raw.fx;\n" for i in range(30)}})
    _scan(root, cache, workers=2)
    _write(root, {"ddl/raw.sql": REPO["ddl/raw.sql"].replace("rate REAL", "rate REAL, src TEXT")})
    result = _scan(root, cache, workers=2)
    assert result.cache is not None and result.cache.extracted == 32  # DDL + sql/fx.sql + 30 readers of raw.fx


def test_cli_reports_cache_reuse(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    _write(root, REPO)
    arguments = ["scan", str(root), "-o", str(tmp_path / "out"), "-f", "json", "--cache-dir", str(tmp_path / "c")]
    assert CliRunner().invoke(app, arguments).exit_code == 0
    outcome = CliRunner().invoke(app, arguments)
    assert outcome.exit_code == 0, outcome.output
    assert "5 reused / 0 extracted, schemas reused" in outcome.output


SHOP = {
    "shop/__init__.py": "",
    "shop/models.py": """
        from django.db import models


        class Check(models.Model):
            name = models.CharField(max_length=80)


        class Order(models.Model):
            name = models.CharField(max_length=80)
    """,
    "shop/lookup.py": """
        from django.shortcuts import get_object_or_404

        from shop.models import Check, Order


        def find(code) -> Check:
            return get_object_or_404(Check, pk=code)
    """,
    "shop/views.py": """
        from django.http import JsonResponse

        from shop.lookup import find


        def rename(request, code):
            row = find(code)
            row.name = request.POST["name"]
            row.save()
            return JsonResponse({})
    """,
}


def test_the_rows_a_helper_returns_are_a_fact_its_callers_depend_on(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, SHOP)

    def updated(result: ScanResult) -> set[str]:
        return {a.dataset.name for a in result.graph.accesses if a.attributes.get("statement") == "UPDATE"}

    assert updated(_scan(root, cache)) == {"shop_check"}
    _write(root, {"shop/lookup.py": SHOP["shop/lookup.py"].replace("-> Check", "-> Order")})
    result = _scan(root, cache)
    assert updated(result) == {"shop_order"}, "the view is read again: what find() returns changed"
    assert _graph(result) == _graph(Scanner(ScanConfig(load_plugins=False)).scan(root))
