from __future__ import annotations

import pytest

from lineage_scanner.analysis.sql import SqlAnalyzer, looks_like_sql, render_template
from lineage_scanner.domain.models import SchemaField, TransformationType

analyzer = SqlAnalyzer()


def test_insert_select_with_cte_and_column_lineage() -> None:
    analysis = analyzer.analyze(
        """
        INSERT INTO mart.daily_pnl (trade_date, desk, pnl)
        WITH t AS (SELECT trade_date, desk_id, qty * price AS notional FROM raw.trades)
        SELECT t.trade_date, d.name, SUM(t.notional) FROM t JOIN ref.desks d ON d.id = t.desk_id GROUP BY 1, 2
        """
    )
    (statement,) = analysis.statements
    assert statement.statement_type == "INSERT"
    assert statement.targets == ("mart.daily_pnl",)
    assert set(statement.sources) == {"raw.trades", "ref.desks"}
    assert "t" not in statement.sources
    columns = {(c.target_column, c.source_table, c.source_column, c.transformation) for c in statement.columns}
    assert ("trade_date", "raw.trades", "trade_date", TransformationType.IDENTITY) in columns
    assert ("desk", "ref.desks", "name", TransformationType.IDENTITY) in columns
    assert ("pnl", "raw.trades", "qty", TransformationType.AGGREGATION) in columns
    assert ("pnl", "raw.trades", "price", TransformationType.AGGREGATION) in columns


def test_transformation_classification() -> None:
    (statement,) = analyzer.analyze("CREATE TABLE out AS SELECT a + b AS s, c FROM src").statements
    kinds = {c.target_column: c.transformation for c in statement.columns}
    assert kinds["s"] is TransformationType.TRANSFORMATION
    assert kinds["c"] is TransformationType.IDENTITY


@pytest.mark.parametrize(
    ("sql", "kind", "sources", "targets"),
    [
        ("MERGE INTO dim.i USING stg.i s ON dim.i.id = s.id WHEN MATCHED THEN UPDATE SET name = s.name",
         "MERGE", {"stg.i"}, {"dim.i"}),
        ("UPDATE a SET x = b.y FROM b WHERE a.id = b.id", "UPDATE", {"b"}, {"a"}),
        ("DELETE FROM audit.log WHERE id IN (SELECT id FROM audit.expired)", "DELETE", {"audit.expired"}, {"audit.log"}),
        ("CREATE OR REPLACE VIEW v AS SELECT * FROM t1 JOIN t2 USING (id)", "CREATE_VIEW", {"t1", "t2"}, {"v"}),
        ("SELECT a INTO new_t FROM old_t", "SELECT_INTO", {"old_t"}, {"new_t"}),
        ("TRUNCATE TABLE stage.x", "TRUNCATE", set(), {"stage.x"}),
        ("SELECT * FROM dual", "SELECT", set(), set()),
        ("SELECT t.table_name FROM information_schema.tables t JOIN pg_type p ON p.oid = t.x", "SELECT", set(), set()),
        ("SELECT * FROM pg_catalog.pg_class c, sqlite_master m, raw.pg_type r", "SELECT", {"raw.pg_type"}, set()),
    ],
)  # fmt: skip
def test_statement_types(sql: str, kind: str, sources: set[str], targets: set[str]) -> None:
    (statement,) = analyzer.analyze(sql).statements
    assert statement.statement_type == kind
    assert set(statement.sources) == sources
    assert set(statement.targets) == targets


def test_copy_and_table_functions() -> None:
    statements = (
        SqlAnalyzer("snowflake")
        .analyze("COPY INTO raw.px FROM 's3://drop/px/'; SELECT * FROM read_parquet('data/t/*.parquet')")
        .statements
    )
    assert statements[0].targets == ("raw.px",)
    assert statements[0].external_sources == ("s3://drop/px/",)
    assert statements[1].external_sources == ("data/t/*.parquet",)


def test_postgres_copy_to_file() -> None:
    (statement,) = SqlAnalyzer("postgres").analyze("COPY (SELECT * FROM t) TO '/tmp/t.csv'").statements
    assert statement.sources == ("t",)
    assert statement.external_targets == ("/tmp/t.csv",)


def test_line_numbers_and_fallback() -> None:
    analysis = analyzer.analyze("-- header\nSELECT * FROM a;\n\nTHIS IS NOT SQL FROM foo JOIN bar;")
    assert [s.line for s in analysis.statements] == [2, 4]
    assert analysis.statements[1].parsed is False
    assert set(analysis.statements[1].sources) == {"foo", "bar"}
    assert analysis.errors


def test_ddl_is_not_data_write() -> None:
    (create,) = analyzer.analyze("CREATE TABLE t (a INT, b TEXT)").statements
    assert create.targets == ("t",)
    assert create.target_columns == ("a", "b")
    assert create.writes_data is False


def test_ddl_declares_column_types_keys_nullability_and_comments() -> None:
    table, keyed, view = analyzer.definitions(
        "CREATE TABLE mart.t (id BIGINT PRIMARY KEY, d DATE NOT NULL, desk VARCHAR(64) NOT NULL COMMENT 'Desk code',"
        " pnl NUMERIC(18, 2), n INTEGER NULL, PRIMARY KEY (d, desk));"
        "CREATE TABLE u (a INT, b TEXT, CONSTRAINT pk_u PRIMARY KEY (a));"
        "CREATE VIEW v AS SELECT id FROM mart.t;"
    )
    assert table.fields == (
        SchemaField("id", "BIGINT", False, True),
        SchemaField("d", "DATE", False, True),
        SchemaField("desk", "VARCHAR(64)", False, True, "Desk code"),
        SchemaField("pnl", "DECIMAL(18, 2)"),
        SchemaField("n", "INT", True),
    )
    assert keyed.fields == (SchemaField("a", "INT", False, True), SchemaField("b", "TEXT"))
    assert view.fields == (), "a view declares no types: its columns come from its query"


def test_dbt_templating() -> None:
    info = render_template(
        "{{ config(materialized='table') }}\n{# note #}\nselect * from {{ ref('stg_x') }} "
        "join {{ source('crm', 'accounts') }} a on 1=1 where d > '{{ var(\"start\") }}' {% if x %}{% endif %}"
    )
    assert info.is_dbt
    assert info.materialized == "table"
    assert info.refs == ("stg_x",)
    assert info.sources == ("crm.accounts",)
    assert "stg_x" in info.sql and "crm.accounts" in info.sql and "{%" not in info.sql


def test_driver_placeholders_parse() -> None:
    analysis = analyzer.analyze("SELECT a FROM t WHERE x = %s AND y = %(name)s AND z = '{day}' AND w = ${v}")
    assert analysis.statements[0].sources == ("t",)
    assert analysis.statements[0].parsed


def test_templated_table_names_survive() -> None:
    (statement,) = analyzer.analyze("SELECT * FROM {schema}.trades").statements
    assert statement.sources == ("{schema}.trades",)


@pytest.mark.parametrize(
    ("text", "strict", "expected"),
    [
        ("SELECT a FROM t", True, True),
        ("select a, b from t where x = 1", True, True),
        ("Select a file from the list.", True, False),
        ("select the best option from the menu", True, False),
        ("INSERT INTO t VALUES (1)", True, True),
        ("WITH x AS (SELECT 1) SELECT * FROM x", False, True),
        ("update the README", False, False),
        ("create a new account", False, False),
        ("MERGE INTO a USING b ON a.id = b.id WHEN MATCHED THEN DELETE", False, True),
    ],
)
def test_looks_like_sql(text: str, strict: bool, expected: bool) -> None:
    assert looks_like_sql(text, strict=strict) is expected
