"""Detection matrix: one realistic snippet per ecosystem, through the real analyzer."""

from __future__ import annotations

import pytest

from tests.conftest import AnalyzeCode, flows, ids


@pytest.mark.parametrize(
    ("language", "source", "expected"),
    [
        ("python", 'import pandas as pd\npd.read_parquet("s3://lake/px.parquet")', {"s3://lake/px.parquet"}),
        ("python", 'import polars as pl\npl.scan_csv("data/t.csv").sink_parquet("out/t.parquet")',
         {"file://data/t.csv", "file://out/t.parquet"}),
        ("python", 'import duckdb\nduckdb.sql("CREATE TABLE a AS SELECT * FROM read_csv_auto(\'x.csv\')")',
         {"warehouse://a", "file://x.csv"}),
        ("python", 'import yfinance as yf\nyf.download("AAPL MSFT")', {"yfinance://AAPL", "yfinance://MSFT"}),
        ("python", 'from xbbg import blp\nblp.bdh("SPX Index", "PX_LAST")', {"bloomberg://SPX Index"}),
        ("python", 'import wrds\ndb = wrds.Connection()\ndb.get_table(library="crsp", table="dsf")',
         {"wrds://crsp.dsf", "wrds://wrds"}),
        ("python", 'import ccxt\nex = ccxt.binance()\nex.fetch_ohlcv("BTC/USDT")\nex.create_order("BTC/USDT")',
         {"ccxt://BTC/USDT", "ccxt://orders"}),
        ("python", 'from kafka import KafkaConsumer\nKafkaConsumer("md.ticks")', {"kafka://md.ticks"}),
        ("python", 'import requests\nrequests.post("https://api.x.com/v1/orders", json={})',
         {"https://api.x.com/v1/orders"}),
        ("python", 'class T(Base):\n    __tablename__ = "trades"', {"warehouse://trades"}),
        ("python", '@app.get("/positions/{account}")\ndef get(account): ...', {"endpoint://positions/{account}"}),
        ("java", 'class A { void f() { new FileReader("in/a.csv"); stmt.executeUpdate("DELETE FROM x.y"); } }',
         {"file://in/a.csv", "warehouse://x.y"}),
        ("kotlin", 'fun f() { File("data/x.json").readText() }', {"file://data/x.json"}),
        ("scala", 'val df = spark.read.option("h", "true").csv("s3a://b/k.csv")', {"s3://b/k.csv"}),
        ("typescript", 'const r = await fetch("https://api.y.io/v1/q");', {"https://api.y.io/v1/q"}),
        ("javascript", 'const c = new MongoClient("mongodb://m:27017/app"); c.db("app").collection("users");',
         {"mongodb://m:27017/app", "mongodb://app.users"}),
        ("go", 'db, _ := sql.Open("mysql", "u:p@tcp(my:3306)/shop")', {"mysql://my:3306/shop"}),
        ("csharp", 'var x = File.ReadAllText(@"C:\\data\\in.csv"); var c = new SqlConnection("Server=s;Database=d");',
         {"file://C:/data/in.csv", "sqlserver://s/d"}),
        ("rust", 'let rows = sqlx::query("SELECT id FROM accounts").fetch_all(&pool).await?;', {"warehouse://accounts"}),
        ("ruby", 'rows = CSV.read("data/r.csv")\nconn.exec("SELECT * FROM t")', {"file://data/r.csv", "warehouse://t"}),
        ("php", '<?php $pdo = new PDO("pgsql:host=pg;dbname=app"); file_put_contents("out.json", $x);',
         {"postgres://pg/app", "file://out.json"}),
        ("r", 'df <- read.csv("in.csv")\nsaveRDS(df, "out.rds")\ndbWriteTable(con, "mart.t", df)',
         {"file://in.csv", "file://out.rds", "warehouse://mart.t"}),
        ("julia", 'df = CSV.read("px.csv", DataFrame)\nCSV.write("out.csv", df)', {"file://px.csv", "file://out.csv"}),
        ("matlab", "T = readtable('px.csv');\nwritetable(T, 'out.xlsx');", {"file://px.csv", "file://out.xlsx"}),
    ],
)  # fmt: skip
def test_detection_matrix(analyze_code: AnalyzeCode, language: str, source: str, expected: set[str]) -> None:
    result = analyze_code(source, language)
    assert expected <= ids(result), f"missing {expected - ids(result)}; got {ids(result)}"


def test_modes_are_reported(analyze_code: AnalyzeCode) -> None:
    result = analyze_code(
        'import pandas as pd\ndf = pd.read_csv("in.csv")\ndf.to_parquet("out.parquet")\nopen("log.txt", "a")'
    )
    assert ids(result, "read") >= {"file://in.csv"}
    assert ids(result, "write") >= {"file://out.parquet", "file://log.txt"}


def test_intra_and_inter_procedural_flows(analyze_code: AnalyzeCode) -> None:
    result = analyze_code(
        """
import pandas as pd

def load(path):
    return pd.read_csv(path)

def save(frame, target):
    frame.to_parquet(target)

def main():
    prices = load("prices.csv")
    fx = pd.read_parquet("fx.parquet")
    unrelated = pd.read_json("other.json")
    out = prices.merge(fx)
    save(out, "out.parquet")
"""
    )
    edges = flows(result)
    assert ("file://prices.csv", "file://out.parquet") in edges
    assert ("file://fx.parquet", "file://out.parquet") in edges
    assert ("file://other.json", "file://out.parquet") not in edges


def test_class_state_flows(analyze_code: AnalyzeCode) -> None:
    result = analyze_code(
        """
import pandas as pd
class Job:
    def extract(self):
        self.df = pd.read_csv("in.csv")
    def load(self):
        self.df.to_csv("out.csv")
"""
    )
    assert ("file://in.csv", "file://out.csv") in flows(result)


def test_embedded_sql_column_lineage(analyze_code: AnalyzeCode) -> None:
    result = analyze_code('cursor.execute("INSERT INTO mart.x (a) SELECT SUM(v) FROM raw.y")')
    (flow,) = [f for f in result.flows if f.target.id == "warehouse://mart.x"]
    assert flow.source.id == "warehouse://raw.y"
    assert [(c.target_column, c.source_column, c.transformation.value) for c in flow.columns] == [
        ("a", "v", "AGGREGATION")
    ]


def test_literals_and_dynamic_sources(analyze_code: AnalyzeCode) -> None:
    result = analyze_code(
        'import pandas as pd\nURL = "jdbc:postgresql://pg:5432/db"\nDOC = "https://github.com/x/y"\n'
        "def f(p):\n    return pd.read_csv(p)\n"
    )
    found = ids(result)
    assert "postgres://pg:5432/db" in found
    assert not any("github.com" in d for d in found)
    assert any(d.startswith("dynamic://") for d in found)


def test_prose_and_headers_around_a_path_are_no_path(analyze_code: AnalyzeCode) -> None:
    result = analyze_code(
        'HEADER = "attachment; filename=export.json"\n'
        'HINT = "e.g. /data/exports/users.csv"\n'
        'FEED = "/mnt/vendor drop/feed.csv"\n'
        'DEPS = "requirements-dev.txt"\n'
    )
    found = ids(result)
    assert not any("export.json" in d or "users.csv" in d or "requirements" in d for d in found)
    assert any(d.endswith("vendor drop/feed.csv") for d in found), "a path may hold a space"


def test_secrets_never_reach_results(analyze_code: AnalyzeCode) -> None:
    result = analyze_code('engine = create_engine("postgresql://admin:Hunter22@db:5432/prod")')
    rendered = repr(result)
    assert "Hunter22" not in rendered
    assert "postgres://db:5432/prod" in ids(result)
