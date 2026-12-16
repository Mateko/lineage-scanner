from __future__ import annotations

import json

from tests.conftest import ExtractFile, flows, ids


def test_dbt_model_becomes_relation_with_column_lineage(extract_file: ExtractFile) -> None:
    result = extract_file(
        "dbt/models/marts/fct_orders.sql",
        "{{ config(materialized='table') }}\nselect o.id, sum(f.qty) as qty\nfrom {{ ref('stg_orders') }} o\n"
        "join {{ source('oms', 'fills') }} f on f.order_id = o.id\ngroup by o.id",
    )
    assert ids(result, "write") == {"warehouse://fct_orders"}
    assert ids(result, "read") == {"warehouse://stg_orders", "warehouse://oms.fills"}
    (flow,) = [f for f in result.flows if f.source.id == "warehouse://oms.fills"]
    assert {(c.target_column, c.source_column, c.transformation.value) for c in flow.columns} == {
        ("qty", "qty", "AGGREGATION"),
        ("", "order_id", "JOIN"),
    }
    assert all(a.attributes.get("materialized") == "table" for a in result.accesses)


def test_plain_sql_file(extract_file: ExtractFile) -> None:
    result = extract_file("etl/load.sql", "INSERT INTO a SELECT * FROM b;\nSELECT * FROM c;")
    assert ("warehouse://b", "warehouse://a") in flows(result)
    assert "warehouse://c" in ids(result, "read")
    assert {a.location.line for a in result.accesses if a.dataset.id == "warehouse://c"} == {2}


def test_notebook_cells_and_sql_magic(extract_file: ExtractFile) -> None:
    notebook = {
        "cells": [
            {"cell_type": "code", "source": "import pandas as pd\ndf = pd.read_csv('in.csv')\n!ls -la"},
            {"cell_type": "code", "source": "%%sql\nSELECT * FROM research.signals"},
            {"cell_type": "code", "source": "%sql SELECT * FROM inline.t\ndf.to_parquet('out.parquet')"},
        ],
        "metadata": {"kernelspec": {"language": "python"}},
    }
    result = extract_file("nb/research.ipynb", json.dumps(notebook))
    assert {"file://in.csv", "warehouse://research.signals", "warehouse://inline.t"} <= ids(result, "read")
    assert ("file://in.csv", "file://out.parquet") in flows(result)
    cells = {a.dataset.id: a.attributes.get("cell") for a in result.accesses}
    assert cells["file://in.csv"] == "1" and cells["warehouse://research.signals"] == "2"


def test_yaml_config_values(extract_file: ExtractFile) -> None:
    result = extract_file(
        "config/app.yml",
        "spring:\n  datasource:\n    url: jdbc:mysql://db:3306/shop\n    password: x\n"
        "pipeline:\n  source_table: raw.events\n  output_topic: events.clean\n  s3_bucket: lake\n"
        "  export_path: s3://exports/daily/\n  query: SELECT a FROM b.c\n"
        "db:\n  host: pg.local\n  port: 5432\n  database: md\n  driver: postgresql\n"
        "homepage: https://example.org/docs\n",
    )
    found = ids(result)
    assert {"mysql://db:3306/shop", "warehouse://raw.events", "kafka://events.clean", "s3://lake/",
            "s3://exports/daily", "warehouse://b.c", "postgres://pg.local:5432/md"} <= found  # fmt: skip
    modes = {a.dataset.id: a.mode.value for a in result.accesses}
    assert modes["warehouse://raw.events"] == "read"
    assert modes["kafka://events.clean"] == "write"
    assert not any("example.org" in d for d in found)


def test_config_paths_to_the_tools_of_the_code_base_are_no_data(extract_file: ExtractFile) -> None:
    result = extract_file(
        "frontend/tsconfig.app.json",
        json.dumps({"extends": "../tsconfig.json", "deps": "backend/requirements*.txt", "seed": "data/seed/users.csv"}),
    )
    assert ids(result) == {"file://data/seed/users.csv"}


def test_env_properties_and_xml(extract_file: ExtractFile) -> None:
    env = extract_file("deploy/.env", "export DATABASE_URL=postgres://u:pw@pg:5432/app\nDEBUG=true\n")
    assert ids(env) == {"postgres://pg:5432/app"}
    assert all("pw" not in a.evidence.split("@")[0].split(":")[-1] for a in env.accesses)
    props = extract_file("app.properties", "spring.datasource.url=jdbc:postgresql://pp:5432/x\n")
    assert ids(props) == {"postgres://pp:5432/x"}
    xml = extract_file(
        "mapper.xml",
        '<mapper><select id="find">SELECT id FROM orders.trade WHERE x = 1</select>'
        '<property name="url">jdbc:oracle:thin:@ora:1521:DB</property></mapper>',
    )
    assert {"warehouse://orders.trade", "oracle://ora:1521/DB"} <= ids(xml)


def test_docker_compose_and_ci_run_steps(extract_file: ExtractFile) -> None:
    compose = extract_file(
        "docker-compose.yml",
        "services:\n  db:\n    image: postgres:16\n  q:\n    image: bitnami/kafka\n  web:\n    image: nginx\n",
    )
    assert ids(compose) == {"postgres://db", "kafka://q"}
    ci = extract_file(
        ".github/workflows/etl.yml",
        "jobs:\n  load:\n    steps:\n      - run: aws s3 cp s3://drop/x.csv data/x.csv\n",
    )
    assert ("s3://drop/x.csv", "file://data/x.csv") in flows(ci)


def test_dbt_sources_yaml(extract_file: ExtractFile) -> None:
    result = extract_file(
        "models/sources.yml",
        "version: 2\nsources:\n  - name: crm\n    tables:\n      - name: accounts\n      - name: contacts\n",
    )
    assert ids(result) == {"warehouse://crm.accounts", "warehouse://crm.contacts"}


def test_openapi_and_asyncapi(extract_file: ExtractFile) -> None:
    openapi = extract_file(
        "api/spec.yaml",
        "openapi: 3.0.0\nservers:\n  - url: https://svc.io/v1\npaths:\n  /orders/{id}:\n    get: {}\n    delete: {}\n",
    )
    assert ids(openapi) == {"https://svc.io/v1/orders/{id}"}
    assert {a.attributes["http_method"] for a in openapi.accesses} == {"GET", "DELETE"}
    asyncapi = extract_file(
        "api/events.yaml",
        "asyncapi: 2.6.0\nservers:\n  prod:\n    url: broker:9092\n    protocol: kafka\n"
        "channels:\n  trades.executed:\n    subscribe: {}\n  orders.new:\n    publish: {}\n",
    )
    modes = {a.dataset.id: a.mode.value for a in asyncapi.accesses}
    assert modes == {"kafka://broker:9092/trades.executed": "write", "kafka://broker:9092/orders.new": "read"}


def test_terraform(extract_file: ExtractFile) -> None:
    result = extract_file(
        "infra/data.tf",
        'resource "aws_s3_bucket" "raw" {\n  bucket = "raw-${var.env}"\n}\n'
        'resource "google_bigquery_table" "t" {\n  dataset_id = "mart"\n  table_id = "pnl"\n}\n'
        'resource "aws_db_instance" "db" {\n  identifier = "oms"\n  engine = "aurora-postgresql"\n}\n'
        'resource "aws_iam_role" "r" {\n  name = "x"\n}\n',
    )
    assert ids(result) == {"s3://raw-{var.env}/", "bigquery://mart.pnl", "postgres://oms"}


def test_shell_cli_commands(extract_file: ExtractFile) -> None:
    result = extract_file(
        "scripts/run.sh",
        "#!/bin/bash\n"
        "gsutil cp gs://src/a.parquet \\\n  gs://dst/a.parquet\n"
        "curl -X POST https://hooks.example.io/notify -d '{}'\n"
        'psql $URL -c "INSERT INTO t2 SELECT * FROM t1"\n'
        "bq load mart.prices gs://src/prices.csv\n"
        "kafka-console-producer --topic alerts --bootstrap-server k:9092\n",
    )
    edges = flows(result)
    assert ("gs://src/a.parquet", "gs://dst/a.parquet") in edges
    assert ("warehouse://t1", "warehouse://t2") in edges
    assert ("gs://src/prices.csv", "bigquery://mart.prices") in edges
    assert "https://hooks.example.io/notify" in ids(result, "write")
    assert "kafka://alerts" in ids(result, "write")
    assert {a.location.line for a in result.accesses if a.dataset.id == "warehouse://t1"} == {5}
