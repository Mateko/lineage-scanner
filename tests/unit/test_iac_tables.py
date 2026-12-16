"""Tables and views declared as infrastructure: schemas, view lineage, Terraform data movement."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from textwrap import dedent

from lineage_scanner.analysis.iac.tables import TableDefinition, bigquery_sql, glue_view
from lineage_scanner.analysis.sql.analyzer import SqlAnalyzer
from lineage_scanner.analysis.sql.mapper import SqlContext, SqlLineageMapper, quote_name
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.cloud import cloud_dataset
from lineage_scanner.domain.models import UNIT_ATTRIBUTE, DatasetKind, Job, SchemaField
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.pipeline.scanner import Scanner
from lineage_scanner.schemas import InfrastructureSchemaProvider
from tests.conftest import ExtractFile, flows, ids

_PRESTO = {"originalSql": "SELECT symbol, AVG(px) AS avg_px FROM lake.ticks GROUP BY symbol",
           "columns": [{"name": "symbol", "type": "varchar"}, {"name": "avg_px", "type": "double"}]}  # fmt: skip
PRESTO_VIEW = "/* Presto View: " + base64.b64encode(json.dumps(_PRESTO).encode()).decode() + " */"

BIGQUERY_TF = dedent("""
    variable "project" {}
    locals {
      schemas = { for f in fileset(path.module, "schemas/*.json") : trimsuffix(basename(f), ".json") => f }
    }
    resource "google_bigquery_dataset" "mart" {
      dataset_id = "mart"
    }
    resource "google_bigquery_table" "raw" {
      for_each   = local.schemas
      dataset_id = google_bigquery_dataset.mart.dataset_id
      table_id   = each.key
      schema     = file("${path.module}/${each.value}")
    }
    resource "google_bigquery_table" "enriched" {
      dataset_id = google_bigquery_dataset.mart.dataset_id
      table_id   = "trades_enriched"
      view {
        query = <<-SQL
          SELECT *, px * qty AS notional
          FROM `${var.project}.mart.trades`
        SQL
        use_legacy_sql = false
      }
    }
    resource "google_bigquery_table" "legacy" {
      dataset_id = "mart"
      table_id   = "legacy_v"
      view {
        query = "SELECT px FROM [my-proj:mart.trades]"
      }
    }
    resource "google_bigquery_table" "vendor" {
      dataset_id = "mart"
      table_id   = "vendor_prices"
      external_data_configuration {
        source_format = "PARQUET"
        source_uris   = ["gs://vendor/prices/*.parquet"]
      }
    }
    resource "google_bigquery_data_transfer_config" "snapshot" {
      data_source_id         = "scheduled_query"
      destination_dataset_id = "mart"
      params = {
        destination_table_name_template = "positions"
        query                           = "SELECT px FROM mart.trades_enriched"
      }
    }
    resource "google_bigquery_job" "jobs" {
      job_id = "load"
      load {
        source_uris = ["gs://vendor/quotes.csv"]
        destination_table {
          dataset_id = "mart"
          table_id   = "quotes"
        }
      }
      extract {
        destination_uris = ["gs://exports/trades.avro"]
        source_table {
          dataset_id = "mart"
          table_id   = "trades"
        }
      }
    }
""")
GLUE_TF = dedent(f'''
    resource "aws_glue_catalog_table" "ticks" {{
      name          = "ticks"
      database_name = "lake"
      storage_descriptor {{
        location = "s3://lake/ticks/"
        columns {{
          name = "symbol"
          type = "string"
        }}
        columns {{
          name = "px"
          type = "double"
        }}
      }}
      partition_keys {{
        name = "dt"
        type = "string"
      }}
    }}
    resource "aws_glue_catalog_table" "avg_px" {{
      name               = "avg_px"
      database_name      = "lake"
      table_type         = "VIRTUAL_VIEW"
      view_original_text = "{PRESTO_VIEW}"
    }}
    resource "aws_athena_named_query" "top" {{
      name     = "top"
      database = "lake"
      query    = "INSERT INTO lake.top SELECT symbol FROM lake.avg_px"
    }}
''')
SNOWFLAKE_TF = dedent("""
    resource "snowflake_table" "fills" {
      database = "QUANT"
      schema   = "RAW"
      name     = "FILLS"
      column {
        name     = "FILL_ID"
        type     = "NUMBER(38,0)"
        nullable = false
        comment  = "Fill of an order"
      }
    }
    resource "snowflake_dynamic_table" "agg" {
      database = "QUANT"
      schema   = "MART"
      name     = "AGG"
      query    = "SELECT COUNT(FILL_ID) AS n FROM QUANT.RAW.FILLS"
    }
    resource "snowflake_task" "purge" {
      database      = "QUANT"
      schema        = "RAW"
      name          = "PURGE"
      sql_statement = "DELETE FROM QUANT.RAW.FILLS WHERE FILL_ID IS NULL"
    }
""")
CLOUDFORMATION = dedent(f'''
    AWSTemplateFormatVersion: "2010-09-09"
    Parameters:
      Db: {{Type: String, Default: lake}}
    Resources:
      Ticks:
        Type: AWS::Glue::Table
        Properties:
          DatabaseName: !Ref Db
          TableInput:
            Name: ticks
            StorageDescriptor:
              Location: s3://lake/ticks/
              Columns: [{{Name: symbol, Type: string, Comment: Ticker}}, {{Name: px, Type: double}}]
            PartitionKeys: [{{Name: dt, Type: string}}]
      AvgPx:
        Type: AWS::Glue::Table
        Properties:
          DatabaseName: !Ref Db
          TableInput:
            Name: avg_px
            TableType: VIRTUAL_VIEW
            ViewOriginalText: "{PRESTO_VIEW}"
      Positions:
        Type: AWS::S3Tables::Table
        Properties:
          Namespace: risk
          TableName: positions
          OpenTableFormat: ICEBERG
          IcebergMetadata:
            IcebergSchema:
              SchemaFieldList: [{{Name: book, Type: string, Required: true}}, {{Name: qty, Type: long}}]
''')
KUBERNETES = dedent("""
    apiVersion: bigquery.cnrm.cloud.google.com/v1beta1
    kind: BigQueryTable
    metadata:
      name: venue-stats
    spec:
      resourceID: venue_stats
      datasetRef:
        external: projects/my-proj/datasets/mart
      view:
        useLegacySql: false
        query: |
          SELECT venue, COUNT(*) AS trades
          FROM `my-proj.mart.trades`
          GROUP BY venue
    ---
    apiVersion: bigquery.gcp.upbound.io/v1beta2
    kind: Table
    metadata:
      name: quotes
      annotations:
        crossplane.io/external-name: quotes_raw
    spec:
      forProvider:
        datasetId: mart
        schema: '[{"name": "bid"}, {"name": "ask"}]'
        externalDataConfiguration:
          - sourceUris: ["gs://vendor/quotes/*.csv"]
    ---
    apiVersion: glue.aws.upbound.io/v1beta1
    kind: CatalogTable
    metadata:
      name: fills
    spec:
      forProvider:
        databaseName: lake
        storageDescriptor:
          - location: s3://lake/fills/
            columns: [{name: fill_id, type: bigint}]
        partitionKeys: [{name: dt, type: string}]
""")


def _repo(root: Path) -> Path:
    files = {
        "infra/bq/main.tf": BIGQUERY_TF,
        "infra/bq/schemas/trades.json": json.dumps(
            [
                {"name": "trade_id", "type": "STRING", "mode": "REQUIRED", "description": "Exchange trade id"},
                {"name": "px", "type": "NUMERIC"},
                {"name": "qty", "type": "INT64", "mode": "REPEATED"},
            ]
        ),
        "infra/glue/main.tf": GLUE_TF,
        "infra/snowflake/main.tf": SNOWFLAKE_TF,
        "infra/cfn/template.yaml": CLOUDFORMATION,
        "k8s/tables.yaml": KUBERNETES,
    }
    for name, content in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(content)
    return root


# ------------------------------------------------------------------ formats


def test_glue_views_and_legacy_bigquery_sql() -> None:
    assert glue_view(PRESTO_VIEW) == (
        _PRESTO["originalSql"],
        (SchemaField("symbol", "varchar"), SchemaField("avg_px", "double")),
    )
    assert glue_view("/* Presto View: not base64! */") == ("", ())
    assert glue_view("SELECT a FROM t", "SELECT `t`.`a` FROM `db`.`t`") == ("SELECT `t`.`a` FROM `db`.`t`", ())
    assert bigquery_sql("SELECT a FROM [p:d.t] JOIN [d.u] USING (k)", legacy=True) == (
        "SELECT a FROM `p.d.t` JOIN `d.u` USING (k)"
    )
    assert TableDefinition("bigquery", "{var.dataset}.trades").catalog_name == "trades"
    assert TableDefinition("bigquery", "mart.{var.table}").catalog_name == ""


def test_canonical_engine_tables() -> None:
    resolver = DatasetResolver()
    assert resolver.table("my-proj.mart.trades", "bigquery") == cloud_dataset("bigquery", "MART.trades",
                                                                              DatasetKind.TABLE)  # fmt: skip
    assert cloud_dataset("bigquery", "my-proj:mart.trades", DatasetKind.TABLE).id == "bigquery://mart.trades"
    assert cloud_dataset("snowflake", "QUANT.RAW.FILLS", DatasetKind.TABLE).id == "snowflake://quant.raw.fills"
    assert cloud_dataset("dynamodb", "Orders", DatasetKind.TABLE).id == "dynamodb://Orders"  # case-sensitive store
    assert resolver.table("mart.trades").id == "warehouse://mart.trades"


def test_derived_relations_and_quoting() -> None:
    mapper = SqlLineageMapper(SqlAnalyzer(), DatasetResolver())
    context = SqlContext(Job("p", "f.tf"), "f.tf", 10, "test", system="bigquery", dialect="bigquery")
    found = mapper.map_derived("mart.v", "\n\nSELECT a FROM `p.mart.t`\n", context)
    assert {(f.source.id, f.target.id) for f in found.flows} == {("bigquery://mart.t", "bigquery://mart.v")}
    assert {a.location.line for a in found.accesses} == {12}
    script = mapper.map_derived("mart.v", "DELETE FROM mart.t WHERE a IS NULL", context)  # not a query: as written
    assert {(a.mode.value, a.dataset.id) for a in script.accesses} == {("write", "bigquery://mart.t")}
    assert quote_name("my-proj.mart.t", "bigquery") == "`my-proj`.mart.t"
    assert quote_name("db.{var.x}", "snowflake") == 'db."{var.x}"'


# ------------------------------------------------------------------ extraction


def test_terraform_tables_views_and_jobs(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    result = Scanner(ScanConfig(load_plugins=False, workers=1)).scan(root)
    edges = {(f.source.id, f.target.id) for f in result.graph.flows}
    assert {
        ("bigquery://mart.trades", "bigquery://mart.trades_enriched"),
        ("bigquery://mart.trades", "bigquery://mart.legacy_v"),
        ("gs://vendor/prices/*.parquet", "bigquery://mart.vendor_prices"),
        ("bigquery://mart.trades_enriched", "bigquery://mart.positions"),
        ("gs://vendor/quotes.csv", "bigquery://mart.quotes"),
        ("bigquery://mart.trades", "gs://exports/trades.avro"),
        ("s3://lake/ticks", "glue://lake.ticks"),
        ("glue://lake.ticks", "glue://lake.avg_px"),
        ("glue://lake.avg_px", "glue://lake.top"),
        ("snowflake://quant.raw.fills", "snowflake://quant.mart.agg"),
        ("bigquery://mart.trades", "bigquery://mart.venue_stats"),
        ("gs://vendor/quotes/*.csv", "bigquery://mart.quotes_raw"),
        ("s3://lake/fills", "glue://lake.fills"),
    } <= edges
    enriched = next(f for f in result.graph.flows if f.target.id == "bigquery://mart.trades_enriched")
    assert ("notional", "px") in {(c.target_column, c.source_column) for c in enriched.columns}
    assert (enriched.location.path, enriched.location.line) == ("infra/bq/main.tf", 20)  # the heredoc's SELECT
    venue = next(f for f in result.graph.flows if f.target.id == "bigquery://mart.venue_stats")
    assert (venue.location.path, venue.location.line) == ("k8s/tables.yaml", 13)  # the block scalar's SELECT
    purge = [a for a in result.graph.accesses if a.detector == "terraform.snowflake_task"]
    assert {(a.mode.value, a.dataset.id) for a in purge} == {("write", "snowflake://quant.raw.fills")}


def test_terraform_findings_carry_the_resource_address(extract_file: ExtractFile) -> None:
    result = extract_file("infra/glue.tf", GLUE_TF)
    units = {a.attributes.get(UNIT_ATTRIBUTE) for a in result.accesses}
    assert units == {"aws_glue_catalog_table.ticks", "aws_glue_catalog_table.avg_px", "aws_athena_named_query.top"}
    assert ("glue://lake.ticks", "glue://lake.avg_px") in flows(result)
    assert "glue://lake.top" in ids(result, "write")


def test_terraform_reference_attributes_and_unknowns(extract_file: ExtractFile) -> None:
    result = extract_file(
        "infra/refs.tf",
        'variable "env" {}\n'
        'resource "google_bigquery_dataset" "d" { dataset_id = "mart" }\n'
        'resource "google_bigquery_table" "t" {\n'
        '  dataset_id = google_bigquery_dataset.d.dataset_id\n'
        '  table_id   = "pnl_${var.env}"\n'
        '}\n'
        'resource "aws_s3_bucket" "b" {\n  for_each = toset(["raw", "curated"])\n  bucket = "q-${each.key}"\n}\n',
    )  # fmt: skip
    assert ids(result) == {"bigquery://mart", "bigquery://mart.pnl_{var.env}", "s3://q-raw/", "s3://q-curated/"}


# ------------------------------------------------------------------ schemas


def test_schema_catalog_from_infrastructure(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    catalog = Scanner(ScanConfig(load_plugins=False, workers=1)).scan(root).catalog
    expected = {
        "mart.trades": ("trade_id", "px", "qty"),
        "mart.trades_enriched": ("trade_id", "px", "qty", "notional"),
        "mart.positions": None,  # a scheduled query's destination is not a declared table
        "lake.ticks": ("symbol", "px", "dt"),
        "lake.avg_px": ("symbol", "avg_px"),
        "quant.raw.fills": ("fill_id",),
        "quant.mart.agg": ("n",),
        "risk.positions": ("book", "qty"),
        "mart.venue_stats": ("venue", "trades"),
        "mart.quotes_raw": ("bid", "ask"),
        "lake.fills": ("fill_id", "dt"),
    }
    for name, columns in expected.items():
        relation = catalog.lookup(name)
        assert (relation.columns if relation is not None else None) == columns, name


def test_infrastructure_declares_column_types_nullability_and_comments(tmp_path: Path) -> None:
    catalog = Scanner(ScanConfig(load_plugins=False, workers=1)).scan(_repo(tmp_path)).catalog

    def fields(name: str) -> list[tuple[str, str, bool | None, str]]:
        relation = catalog.lookup(name)
        assert relation is not None, name
        return [(f.name, f.data_type, f.nullable, f.description) for f in relation.fields]

    assert fields("mart.trades") == [
        ("trade_id", "STRING", False, "Exchange trade id"), ("px", "NUMERIC", True, ""),
        ("qty", "ARRAY<INT64>", True, ""),
    ]  # fmt: skip
    assert fields("quant.raw.fills") == [("fill_id", "NUMBER(38,0)", False, "Fill of an order")]
    assert fields("risk.positions") == [("book", "string", False, ""), ("qty", "long", None, "")]
    assert fields("lake.avg_px") == [("symbol", "varchar", None, ""), ("avg_px", "double", None, "")]
    assert fields("lake.fills") == [("fill_id", "bigint", None, ""), ("dt", "string", None, "")]
    ticks = fields("lake.ticks")  # Terraform and CloudFormation declare it: one completes the other
    assert ticks == [("symbol", "string", None, "Ticker"), ("px", "double", None, ""), ("dt", "string", None, "")]
    assert fields("mart.trades_enriched") == [], "a view inferred from its query declares no types"


def test_schema_inputs_name_the_files_terraform_reads(tmp_path: Path) -> None:
    root = _repo(tmp_path)
    path = root / "infra/bq/main.tf"
    file = SourceFile(path, "infra/bq/main.tf", Language.HCL, path.stat().st_size)
    provider = InfrastructureSchemaProvider()
    assert provider.supports(file)
    assert list(provider.inputs(file)) == [root / "infra/bq/schemas/trades.json"]
    assert provider.supports(SourceFile(root / "x/terraform.tfvars", "x/terraform.tfvars", Language.HCL, 0))
    assert not provider.supports(SourceFile(root / "x/prod.tfvars", "x/prod.tfvars", Language.HCL, 0))
