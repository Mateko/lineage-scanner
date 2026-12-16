"""Schema catalog, schema document formats and repository schema collection."""

from __future__ import annotations

import json
import pickle
from pathlib import Path

import pytest

from lineage_scanner.analysis.sql import RelationSchema, SchemaCatalog, SchemaOrigin
from lineage_scanner.analysis.sql.catalog import PLACEHOLDER, sqlglot_mapping
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import DiscoveryOptions, FileDiscovery
from lineage_scanner.domain.models import Dataset, DatasetKind, SchemaField
from lineage_scanner.pipeline.scanner import Scanner
from lineage_scanner.schemas import SchemaCollector, SchemaFormatError, read_schema_file
from lineage_scanner.schemas.formats import (
    csv_header_relation,
    dbt_artifact_relations,
    dbt_properties_relations,
    information_schema_relations,
    mapping_relations,
)

# ----------------------------------------------------------------------------- catalog


def test_lookup_exact_then_unique_suffix() -> None:
    catalog = SchemaCatalog(
        [
            RelationSchema("raw.trades", ("a",)),
            RelationSchema("stg.orders", ("b",)),
            RelationSchema("mart.orders", ("c",)),
            RelationSchema("Prod.Raw.Fx", ("FX_RATE", "fx_rate", " ")),
        ]
    )
    assert catalog.lookup("RAW.TRADES") is not None
    assert catalog.lookup("trades") == catalog.lookup("raw.trades")
    assert catalog.lookup("prod.raw.trades") == catalog.lookup("raw.trades")
    assert catalog.lookup("orders") is None, "ambiguous names must not resolve"
    assert catalog.lookup("other.trades") is None
    fx = catalog.lookup("fx")
    assert fx is not None and fx.name == "prod.raw.fx" and fx.columns == ("fx_rate",)
    assert "trades" in catalog and len(catalog) == 4


def test_more_trustworthy_origin_wins_regardless_of_order() -> None:
    documented = RelationSchema("t", ("a",), SchemaOrigin.DOCUMENTED)
    declared = RelationSchema("t", ("a", "b"), SchemaOrigin.DECLARED)
    for relations in ([documented, declared], [declared, documented]):
        relation = SchemaCatalog(relations).lookup("t")
        assert relation is not None and relation.columns == ("a", "b")


def test_catalog_completes_the_column_details_of_one_source_with_another() -> None:
    ddl = RelationSchema("mart.pnl", ("day", "pnl"), SchemaOrigin.DECLARED, "ddl.sql",
                         (SchemaField("DAY", "DATE", False), SchemaField("pnl", "DECIMAL(18, 2)")))  # fmt: skip
    docs = RelationSchema("mart.pnl", ("pnl", "day", "desk"), SchemaOrigin.DOCUMENTED, "schema.yml",
                          (SchemaField("pnl", description="Daily P&L"), SchemaField("desk", "TEXT")))  # fmt: skip
    for relations in ([ddl, docs], [docs, ddl]):
        relation = SchemaCatalog(relations).lookup("pnl")
        assert relation is not None and relation.columns == ("day", "pnl"), "the declared columns win"
        assert relation.fields == (
            SchemaField("day", "DATE", False),
            SchemaField("pnl", "DECIMAL(18, 2)", description="Daily P&L"),
        )
    catalog = SchemaCatalog([ddl, RelationSchema("raw.t", ("a",))])
    pnl, raw, api = (Dataset("warehouse", n, k) for n, k in
                     [("mart.pnl", DatasetKind.TABLE), ("raw.t", DatasetKind.TABLE), ("pnl", DatasetKind.API)])  # fmt: skip
    schemas = {s.dataset.id: s for s in catalog.dataset_schemas([pnl, raw, api])}
    assert set(schemas) == {pnl.id, raw.id}, "only tables are looked up"
    assert schemas[pnl.id].detector == "schema.declared" and schemas[pnl.id].source == "ddl.sql"
    assert schemas[raw.id].fields == (SchemaField("a"),), "a column with no details is still a field"
    plain = SchemaCatalog(
        [RelationSchema("mart.pnl", ("day", "pnl"), SchemaOrigin.DECLARED), RelationSchema("raw.t", ("a",))]
    )
    assert catalog.fingerprint == plain.fingerprint, "column details do not change lineage, nor cached results"


def test_catalog_pickles_and_fingerprints() -> None:
    catalog = SchemaCatalog([RelationSchema("raw.trades", ("a", "b"))])
    restored = pickle.loads(pickle.dumps(catalog))
    assert restored.lookup("trades") == catalog.lookup("trades")
    assert restored.fingerprint == catalog.fingerprint
    assert SchemaCatalog().fingerprint != catalog.fingerprint


def test_sqlglot_mapping_pads_to_uniform_depth() -> None:
    catalog = SchemaCatalog([RelationSchema("raw.trades", ("a",)), RelationSchema("prices", ("b",))])
    mapping = sqlglot_mapping(catalog, [("raw", "trades"), ("prices",), ("unknown",), ("a", "b", "c", "d")])
    assert mapping == {PLACEHOLDER: {"raw": {"trades": {"a": "UNKNOWN"}}, PLACEHOLDER: {"prices": {"b": "UNKNOWN"}}}}


# ----------------------------------------------------------------------------- formats


def test_dbt_catalog_mapping_and_list_columns() -> None:
    data = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/catalog/v1.json"},
        "nodes": {
            "model.proj.fct_pnl": {
                "metadata": {"database": "PROD", "schema": "MART", "name": "FCT_PNL"},
                "columns": {"PNL": {"index": 2, "name": "PNL"}, "DAY": {"index": 1, "name": "DAY"}},
            },
            "model.proj.dim_desk.v2": {"metadata": {"name": "DIM_DESK_V2"}, "columns": [{"name": "ID", "index": 1}]},
        },
        "sources": {
            "source.proj.oms.fills": {"metadata": {"schema": "OMS", "name": "FILLS"}, "columns": [{"name": "QTY"}]}
        },
    }
    found = dbt_artifact_relations(data, "catalog.json")
    relations = {(r.name, r.columns, r.origin) for r in found}
    assert ("PROD.MART.FCT_PNL", ("DAY", "PNL"), SchemaOrigin.CATALOG) in relations
    assert ("fct_pnl", ("DAY", "PNL"), SchemaOrigin.CATALOG) in relations
    assert ("dim_desk", ("ID",), SchemaOrigin.CATALOG) in relations
    assert ("oms.fills", ("QTY",), SchemaOrigin.CATALOG) in relations


def test_dbt_catalog_keeps_warehouse_types_and_comments() -> None:
    data = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/catalog/v1.json"},
        "nodes": {"model.p.pnl": {"metadata": {"schema": "mart", "name": "pnl"}, "columns": {
            "day": {"index": 1, "name": "day", "type": "DATE", "comment": None},
            "pnl": {"index": 2, "name": "pnl", "type": "NUMBER(18,2)", "comment": "Daily P&L"},
        }}},
    }  # fmt: skip
    (relation, _) = dbt_artifact_relations(data, "catalog.json")
    assert relation.fields == (SchemaField("day", "DATE"), SchemaField("pnl", "NUMBER(18,2)", description="Daily P&L"))


def test_dbt_documentation_gives_types_descriptions_and_not_null() -> None:
    data = {"version": 2, "models": [{"name": "fct", "columns": [
        {"name": "id", "data_type": "bigint", "constraints": [{"type": "primary_key"}]},
        {"name": "desk", "description": "Desk code", "data_tests": ["not_null", {"accepted_values": {}}]},
        {"name": "region", "tests": [{"not_null": {"config": {}}}]},
        {"name": "note", "constraints": [{"type": "check", "expression": "len(note) < 9"}]},
    ]}]}  # fmt: skip
    (relation,) = dbt_properties_relations(data, "schema.yml")
    assert relation.fields == (
        SchemaField("id", "bigint", False, True),
        SchemaField("desk", "", False, description="Desk code"),
        SchemaField("region", "", False),
        SchemaField("note"),
    )
    manifest = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"},
        "nodes": {"model.p.m": {"resource_type": "model", "name": "m", "columns": {
            "a": {"name": "a", "data_type": "text", "description": "A", "constraints": [{"type": "not_null"}]}}}},
    }  # fmt: skip
    assert dbt_artifact_relations(manifest, "manifest.json")[0].fields == (SchemaField("a", "text", False, False, "A"),)


def test_dbt_manifest_relations() -> None:
    data = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json"},
        "nodes": {
            "model.p.stg": {"resource_type": "model", "name": "stg", "alias": "stg_v", "schema": "s",
                            "relation_name": '"db"."s"."stg_v"', "columns": {"id": {"name": "id"}}},
            "test.p.not_null": {"resource_type": "test", "name": "not_null", "columns": {"x": {}}},
        },
        "sources": {"source.p.oms.fills": {"source_name": "oms", "name": "fills", "identifier": "FILLS_RAW",
                                           "schema": "oms", "columns": {"qty": {"name": "qty"}}}},
    }  # fmt: skip
    names = {r.name for r in dbt_artifact_relations(data, "manifest.json")}
    assert names == {"stg", "stg_v", '"db"."s"."stg_v"', "s.stg_v", "oms.fills", "oms.FILLS_RAW"}


def test_dbt_properties_yaml() -> None:
    data = {
        "version": 2,
        "models": [{"name": "fct", "config": {"alias": "fct_alias"}, "columns": [{"name": "a"}, {"name": "b"}]}],
        "sources": [{"name": "raw", "schema": "landing", "tables": [{"name": "t", "identifier": "T_V1",
                                                                     "columns": [{"name": "c"}]}]}],
    }  # fmt: skip
    relations = {(r.name, r.columns) for r in dbt_properties_relations(data, "schema.yml")}
    assert relations == {("fct", ("a", "b")), ("fct_alias", ("a", "b")), ("raw.t", ("c",)), ("landing.T_V1", ("c",))}


@pytest.mark.parametrize(
    "data",
    [
        {"raw.trades": ["a", "b"]},
        {"raw.trades": {"a": "INT", "b": "TEXT"}},
        {"raw": {"trades": {"a": "INT", "b": "TEXT"}}},
        {"tables": {"raw": {"trades": ["a", "b"]}}},
        {"tables": [{"name": "raw.trades", "columns": ["a", "b"]}]},
    ],
)
def test_mapping_shapes(data: object) -> None:
    assert [(r.name, r.columns) for r in mapping_relations(data, "s")] == [("raw.trades", ("a", "b"))]


def test_mapping_rejects_scalars() -> None:
    with pytest.raises(SchemaFormatError):
        mapping_relations("nope", "s")


def test_mapping_and_information_schema_types() -> None:
    (typed,) = mapping_relations({"raw": {"trades": {"qty": "INT", "sym": "TEXT"}}}, "m.yml")
    assert typed.fields == (SchemaField("qty", "INT"), SchemaField("sym", "TEXT"))
    (listed,) = mapping_relations(
        {"tables": [{"name": "t", "columns": ["a", {"name": "b", "type": "INT", "nullable": False}]}]}, "m.yml"
    )
    assert listed.fields == (SchemaField("a"), SchemaField("b", "INT", False))
    text = (
        "table_schema,table_name,column_name,ordinal_position,data_type,is_nullable,column_comment\n"
        "raw,trades,qty,2,integer,YES,Quantity\nraw,trades,sym,1,text,NO,\n"
    )
    (relation,) = information_schema_relations(text, "cols.csv")
    assert relation.fields == (
        SchemaField("sym", "text", False),
        SchemaField("qty", "integer", True, False, "Quantity"),
    )


def test_information_schema_csv_and_seed_header() -> None:
    text = "TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME,ORDINAL_POSITION\nraw,trades,qty,2\nraw,trades,sym,1\nref,fx,rate,1\n"
    relations = {(r.name, r.columns) for r in information_schema_relations(text, "cols.csv")}
    assert relations == {("raw.trades", ("sym", "qty")), ("ref.fx", ("rate",))}
    with pytest.raises(SchemaFormatError):
        information_schema_relations("a,b\n1,2\n", "bad.csv")
    seed = csv_header_relation("desks", "code, name\nEQ,Equities\n", "seeds/desks.csv")
    assert seed is not None and seed.columns == ("code", "name")
    assert csv_header_relation("empty", "", "x.csv") is None


def test_read_schema_file_dispatches_on_content(tmp_path: Path) -> None:
    (tmp_path / "schema.yml").write_text("raw:\n  trades: [a, b]\n", encoding="utf-8")
    (tmp_path / "ddl.sql").write_text("CREATE TABLE x.y (a INT); CREATE VIEW v AS SELECT 1 AS z", encoding="utf-8")
    (tmp_path / "catalog.json").write_text(
        json.dumps({"metadata": {}, "nodes": {"model.p.m": {"metadata": {"name": "m"}, "columns": {"c": {}}}}}),
        encoding="utf-8",
    )
    (tmp_path / "broken.json").write_text("{", encoding="utf-8")
    assert [r.name for r in read_schema_file(tmp_path / "schema.yml")] == ["raw.trades"]
    assert [(r.name, r.columns) for r in read_schema_file(tmp_path / "ddl.sql")] == [("x.y", ("a",))]
    assert {r.origin for r in read_schema_file(tmp_path / "catalog.json")} == {SchemaOrigin.CATALOG}
    with pytest.raises(SchemaFormatError):
        read_schema_file(tmp_path / "broken.json")


# ----------------------------------------------------------------------------- collection


def _write(root: Path, files: dict[str, str]) -> None:
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")


def test_collector_resolves_view_chains_in_dependency_order(tmp_path: Path) -> None:
    _write(
        tmp_path,
        {
            # Files are discovered alphabetically: the downstream view comes first on purpose.
            "a_mart.sql": "CREATE VIEW mart.v2 AS SELECT v1.*, 1 AS flag FROM stg.v1 v1",
            "b_stg.sql": "CREATE VIEW stg.v1 AS SELECT * FROM raw.t WHERE ok",
            "c_raw.sql": "CREATE TABLE raw.t (id INT, ok BOOLEAN)",
            "d_unknown.sql": "CREATE VIEW u AS SELECT * FROM nowhere",
            "e_docs.yml": "version: 2\nmodels:\n  - name: u\n    columns: [{name: documented}]\n",
        },
    )
    files = list(FileDiscovery(DiscoveryOptions()).discover(tmp_path))
    collection = SchemaCollector.create(load_plugins=False).collect(files)
    catalog = collection.catalog
    v2 = catalog.lookup("mart.v2")
    assert v2 is not None and v2.columns == ("id", "ok", "flag") and v2.origin is SchemaOrigin.INFERRED
    unresolved = catalog.lookup("u")
    assert unresolved is not None and unresolved.origin is SchemaOrigin.DOCUMENTED
    assert collection.diagnostics == ()


def test_dbt_project_artifacts_and_seeds_are_found_outside_discovery(tmp_path: Path) -> None:
    catalog_json = {
        "metadata": {"dbt_schema_version": "https://schemas.getdbt.com/dbt/catalog/v1.json"},
        "nodes": {},
        "sources": {"source.p.oms.fills": {"metadata": {"name": "FILLS"}, "columns": {"QTY": {"index": 1}}}},
    }
    _write(
        tmp_path,
        {
            "dbt/dbt_project.yml": "name: p\nseed-paths: [seeds]\n",
            "dbt/seeds/desks.csv": "code,desk\nEQ,Equities\n",
            "dbt/target/catalog.json": json.dumps(catalog_json),
            "dbt/models/fct.sql": "select f.*, d.desk from {{ source('oms', 'fills') }} f "
            "join {{ ref('desks') }} d on d.code = f.code",
        },
    )
    files = list(FileDiscovery(DiscoveryOptions()).discover(tmp_path))
    assert all("target/" not in f.relative_path for f in files)
    catalog = SchemaCollector.create(load_plugins=False).collect(files).catalog
    fct = catalog.lookup("fct")
    # The catalog only knows QTY, but ``f.code`` proves the column exists, so ``f.*`` includes it.
    assert fct is not None and fct.columns == ("qty", "code", "desk")
    assert {r.name for r in catalog} >= {"oms.fills", "desks", "fct"}


def test_scanner_uses_explicit_schema_files_and_reports_bad_ones(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _write(repo, {"etl.sql": "INSERT INTO mart.out SELECT * FROM raw.trades WHERE qty > 0"})
    _write(tmp_path, {"schemas/cols.csv": "table_schema,table_name,column_name\nraw,trades,qty\nraw,trades,px\n"})
    (tmp_path / "schemas" / "bad.yml").write_text("- just\n- a list of strings\n", encoding="utf-8")
    config = ScanConfig(
        load_plugins=False,
        workers=1,
        schema_files=(tmp_path / "schemas" / "cols.csv", tmp_path / "schemas" / "bad.yml"),
    )
    result = Scanner(config).scan(repo)
    assert {r.name for r in result.catalog} == {"raw.trades"}
    (flow,) = result.graph.flows
    columns = {(c.target_column, c.source_column, c.transformation.value) for c in flow.columns}
    assert columns == {("qty", "qty", "IDENTITY"), ("px", "px", "IDENTITY"), ("", "qty", "FILTER")}
    assert any("bad.yml" in str(d.location) and d.source == "schema" for d in result.graph.diagnostics)


def test_schema_inference_can_be_disabled(tmp_path: Path) -> None:
    _write(tmp_path, {"ddl.sql": "CREATE TABLE t (a INT); INSERT INTO o SELECT * FROM t"})
    enabled = Scanner(ScanConfig(load_plugins=False, workers=1)).scan(tmp_path)
    disabled = Scanner(ScanConfig(load_plugins=False, workers=1, infer_schemas=False)).scan(tmp_path)
    assert enabled.graph.stats().column_mappings == 1
    assert disabled.graph.stats().column_mappings == 0
    assert len(disabled.catalog) == 0
