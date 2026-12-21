"""Column-level lineage: DIRECT/INDIRECT classification, schema-aware star expansion, DML."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

from lineage_scanner.analysis.sql import RelationSchema, SchemaCatalog, SqlAnalyzer
from lineage_scanner.domain.models import DATASET_LEVEL

type Mapping = tuple[str, str, str]  # (target column or "", "table.column", subtype)


def column_lineage(sql: str, analyzer: SqlAnalyzer | None = None) -> set[Mapping]:
    (statement,) = (analyzer or SqlAnalyzer()).analyze(sql).statements
    return {(c.target_column, f"{c.source_table}.{c.source_column}", c.transformation.value) for c in statement.columns}


def test_conditions_and_window_keys_are_indirect_through_ctes() -> None:
    mappings = column_lineage(
        """
        INSERT INTO mart.pos
        WITH f AS (SELECT sym, CASE WHEN side = 'B' THEN qty ELSE -qty END AS sq, ts FROM trades)
        SELECT sym, SUM(sq) AS pos, LAG(sq) OVER (PARTITION BY sym ORDER BY ts) AS prev FROM f GROUP BY sym, sq, ts
        """
    )
    assert {
        ("sym", "trades.sym", "IDENTITY"),
        ("pos", "trades.qty", "AGGREGATION"),
        ("pos", "trades.side", "CONDITIONAL"),
        ("prev", "trades.qty", "TRANSFORMATION"),
        ("prev", "trades.sym", "WINDOW"),
        ("prev", "trades.ts", "WINDOW"),
    } <= mappings
    assert ("pos", "trades.side", "AGGREGATION") not in mappings


def test_column_used_as_value_and_condition_stays_direct() -> None:
    mappings = column_lineage("CREATE TABLE o AS SELECT CASE WHEN qty > 0 THEN qty END AS long_qty FROM t")
    assert mappings == {("long_qty", "t.qty", "TRANSFORMATION")}


def test_iff_and_aggregate_filter_are_conditional() -> None:
    mappings = column_lineage(
        "CREATE TABLE o AS SELECT IF(px > 0, qty, 0) AS q, SUM(qty) FILTER (WHERE side = 'S') AS sold FROM t",
        SqlAnalyzer("duckdb"),
    )
    assert ("q", "t.px", "CONDITIONAL") in mappings
    assert ("sold", "t.side", "CONDITIONAL") in mappings
    assert ("sold", "t.qty", "AGGREGATION") in mappings


def test_dataset_level_filter_join_group_sort() -> None:
    mappings = column_lineage(
        """
        INSERT INTO mart.daily
        SELECT t.sym, SUM(t.qty) AS qty FROM trades t JOIN instruments i ON i.sym = t.sym
        WHERE t.status = 'FILLED' GROUP BY t.sym HAVING SUM(t.qty) > 0 ORDER BY qty DESC
        """
    )
    dataset_level = {(source, kind) for target, source, kind in mappings if target == DATASET_LEVEL}
    assert dataset_level == {
        ("instruments.sym", "JOIN"),
        ("trades.sym", "JOIN"),
        ("trades.status", "FILTER"),
        ("trades.qty", "FILTER"),
        ("trades.sym", "GROUP_BY"),
        ("trades.qty", "SORT"),  # ORDER BY an output alias is traced to its source
    }


def test_filtering_subqueries_and_correlated_references() -> None:
    mappings = column_lineage(
        """
        INSERT INTO out SELECT t.id FROM trades t
        WHERE t.venue IN (SELECT v FROM venues WHERE active)
          AND EXISTS (SELECT 1 FROM limits l WHERE l.account = t.account)
        """
    )
    dataset_level = {(source, kind) for target, source, kind in mappings if target == DATASET_LEVEL}
    assert {("venues.v", "FILTER"), ("venues.active", "FILTER"), ("limits.account", "FILTER")} <= dataset_level
    assert {("trades.venue", "FILTER"), ("trades.account", "FILTER")} <= dataset_level


def test_alias_shadowing_a_source_column_still_yields_lineage() -> None:
    mappings = column_lineage("INSERT INTO x SELECT sym, SUM(q) AS q FROM t GROUP BY sym HAVING q > 0")
    assert {("q", "t.q", "AGGREGATION"), ("", "t.sym", "GROUP_BY"), ("", "t.q", "FILTER")} <= mappings


def test_star_expansion_uses_catalog_with_mixed_qualification() -> None:
    catalog = SchemaCatalog(
        [RelationSchema("raw.trades", ("sym", "qty", "status")), RelationSchema("prices", ("sym", "close"))]
    )
    analyzer = SqlAnalyzer("snowflake", catalog=catalog)
    (statement,) = analyzer.analyze(
        """
        CREATE TABLE out AS WITH t AS (SELECT * FROM raw.trades WHERE status = 'FILLED')
        SELECT t.*, p.close AS px FROM t JOIN prices p ON p.sym = t.sym
        """
    ).statements
    assert statement.output_columns == ("sym", "qty", "status", "px")
    direct = {(c.target_column, c.source_table, c.source_column) for c in statement.columns if c.target_column}
    assert direct == {
        ("sym", "raw.trades", "sym"),
        ("qty", "raw.trades", "qty"),
        ("status", "raw.trades", "status"),
        ("px", "prices", "close"),
    }


def test_unknown_star_gives_no_output_columns() -> None:
    (statement,) = SqlAnalyzer().analyze("CREATE VIEW v AS SELECT * FROM unknown_t").statements
    assert statement.output_columns is None
    assert statement.columns == ()


def test_insert_column_list_maps_expanded_stars_positionally() -> None:
    catalog = SchemaCatalog([RelationSchema("src", ("a", "b"))])
    mappings = column_lineage("INSERT INTO dst (x, y) SELECT * FROM src", SqlAnalyzer(catalog=catalog))
    assert mappings == {("x", "src.a", "IDENTITY"), ("y", "src.b", "IDENTITY")}


def test_merge_column_lineage() -> None:
    mappings = column_lineage(
        """
        MERGE INTO pos t USING fills s ON t.acct = s.acct
        WHEN MATCHED AND s.op = 'U' THEN UPDATE SET t.qty = t.qty + s.qty, avg_px = s.px
        WHEN MATCHED AND s.op = 'D' THEN DELETE
        WHEN NOT MATCHED THEN INSERT (acct, qty) VALUES (s.acct, s.qty)
        """
    )
    assert {
        ("qty", "fills.qty", "TRANSFORMATION"),
        ("qty", "fills.qty", "IDENTITY"),
        ("avg_px", "fills.px", "IDENTITY"),
        ("acct", "fills.acct", "IDENTITY"),
        ("", "fills.acct", "JOIN"),
        ("", "fills.op", "FILTER"),
    } <= mappings


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("UPDATE a SET x = b.y + 1, z = 2 FROM b WHERE a.id = b.id",
         {("x", "b.y", "TRANSFORMATION"), ("", "a.id", "FILTER"), ("", "b.id", "FILTER")}),
        ("SELECT a, b + 1 AS c INTO new_t FROM old_t WHERE d > 0",
         {("a", "old_t.a", "IDENTITY"), ("c", "old_t.b", "TRANSFORMATION"), ("", "old_t.d", "FILTER")}),
    ],
)  # fmt: skip
def test_update_and_select_into(sql: str, expected: set[Mapping]) -> None:
    assert column_lineage(sql) == expected


def test_definitions_and_query_only_detection() -> None:
    analyzer = SqlAnalyzer()
    definitions = analyzer.definitions(
        "CREATE TABLE a (x INT, y TEXT); CREATE VIEW b AS SELECT x FROM a JOIN c ON a.x = c.x; DROP TABLE z"
    )
    assert [(d.name, d.columns, d.query is not None, d.dependencies) for d in definitions] == [
        ("a", ("x", "y"), False, ()),
        ("b", (), True, ("a", "c")),
    ]
    assert analyzer.is_query_only("USE db; SELECT 1 FROM t")
    assert not analyzer.is_query_only("INSERT INTO t SELECT 1")
    assert not analyzer.is_query_only("")


def test_partial_schema_is_completed_by_qualified_references() -> None:
    catalog = SchemaCatalog([RelationSchema("fills", ("qty",)), RelationSchema("desks", ("code", "desk"))])
    analyzer = SqlAnalyzer(catalog=catalog)
    (statement,) = analyzer.analyze(
        "CREATE TABLE fct AS SELECT f.*, d.desk FROM fills f JOIN desks d ON d.code = f.desk_code"
    ).statements
    assert statement.output_columns == ("qty", "desk_code", "desk")
    assert ("", "fills.desk_code", "JOIN") in {
        (c.target_column, f"{c.source_table}.{c.source_column}", c.transformation.value) for c in statement.columns
    }


def test_inconsistent_schema_falls_back_to_schemaless_lineage() -> None:
    # Both tables "have" column x: the unqualified reference is ambiguous for sqlglot.
    catalog = SchemaCatalog([RelationSchema("a", ("x",)), RelationSchema("b", ("x",))])
    mappings = column_lineage(
        "CREATE TABLE o AS SELECT a.x AS ax, y FROM a JOIN b ON a.x = b.x", SqlAnalyzer(catalog=catalog)
    )
    assert ("ax", "a.x", "IDENTITY") in mappings


@pytest.mark.parametrize(
    ("sql", "written", "read"),
    [
        ("INSERT INTO t (a, b) VALUES (1, 2)", ("a", "b"), set()),
        ("INSERT INTO t (a) SELECT x FROM s WHERE y > 0", ("a",), {("s", "x"), ("s", "y")}),
        ("UPDATE t SET a = 1, b = c WHERE id = 3", ("a", "b"), {("t", "c"), ("t", "id")}),
        ("DELETE FROM t WHERE status = 'x'", (), {("t", "status")}),
        (
            "SELECT s.x FROM s JOIN r ON r.id = s.id ORDER BY r.z",
            (),
            {("s", "x"), ("s", "id"), ("r", "id"), ("r", "z")},
        ),
        (
            (
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1 "
                "WHEN NOT MATCHED THEN INSERT (id, b) VALUES (s.id, s.b)"
            ),
            ("a", "id", "b"),
            {("s", "id"), ("s", "b")},
        ),
    ],
)
def test_a_statement_names_the_columns_it_writes_and_reads(
    sql: str, written: tuple[str, ...], read: set[tuple[str, str]]
) -> None:
    (statement,) = SqlAnalyzer().analyze(sql).statements
    assert statement.written_columns == written
    assert read <= set(statement.read_columns)
    if not sql.startswith("MERGE"):
        assert set(statement.read_columns) == read


def test_foreign_keys_are_fields_of_the_schema() -> None:
    (definition,) = SqlAnalyzer().definitions(
        "create table a (id int primary key, b_id int references s.b (id), d int references d, c_id int, e_id int,"
        " foreign key (c_id, e_id) references c (id, e))"
    )
    assert {f.name: f.references for f in definition.fields} == {
        "id": "", "b_id": "s.b.id", "d": "d", "c_id": "c.id", "e_id": "c.e",
    }  # fmt: skip


def test_an_empty_string_in_double_quotes_is_no_column() -> None:
    assert column_lineage("INSERT INTO t SELECT a.id FROM a WHERE TRIM(a.name) != \"\"") == {
        ("id", "a.id", "IDENTITY"), ("", "a.name", "FILTER"),
    }  # fmt: skip


@pytest.mark.parametrize("error", [IndexError, AttributeError, TypeError])
def test_a_failure_inside_the_sql_parser_is_no_failure_of_the_file(
    error: type[Exception], monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object, **__: object) -> None:
        raise error("inside sqlglot")

    monkeypatch.setattr("lineage_scanner.analysis.sql.analyzer.sqlglot.parse_one", fail)
    analysis = SqlAnalyzer().analyze("insert into t select a from s")
    assert [(s.sources, s.targets) for s in analysis.statements] == [(("s",), ("t",))]
    assert analysis.errors


def test_reports_are_the_same_in_every_run() -> None:
    script = """
from lineage_scanner.analysis.sql import RelationSchema, SchemaCatalog, SqlAnalyzer

read = SqlAnalyzer().analyze("insert into t select concat(e, d, c, b, a) as x from s").statements[0]
print([c.source_column for c in read.columns])
catalog = SchemaCatalog([RelationSchema("s", ("id",))])
star = "insert into t select s.* from s where s.e = 1 and s.d = 1 and s.c = 1 and s.b = 1"
print([c.source_column for c in SqlAnalyzer(catalog=catalog).analyze(star).statements[0].columns])
"""
    runs = {
        subprocess.run(
            [sys.executable, "-c", script], env={**os.environ, "PYTHONHASHSEED": str(seed)},
            capture_output=True, text=True, check=True,
        ).stdout
        for seed in range(4)
    }  # fmt: skip
    assert len(runs) == 1
    assert runs.pop().startswith("['a', 'b', 'c', 'd', 'e']\n")
