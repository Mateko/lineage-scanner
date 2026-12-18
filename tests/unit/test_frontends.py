from __future__ import annotations

import pytest

from lineage_scanner.analysis.code.frontends.lexical import LexicalFrontend, tokenize
from lineage_scanner.analysis.code.frontends.python_ast import PythonFrontend
from lineage_scanner.analysis.code.frontends.syntax import literal_body, normalize_callee, profile_for
from lineage_scanner.analysis.code.frontends.treesitter import TreeSitterFrontend, treesitter_available
from lineage_scanner.analysis.code.model import CallSite, CodeModel, FrontendError
from lineage_scanner.discovery.languages import Language


def _call(model: CodeModel, suffix: str) -> CallSite:
    matches = [c for c in model.calls if c.callee.endswith(suffix)]
    assert matches, f"no call ending with {suffix!r}: {[c.callee for c in model.calls]}"
    return matches[0]


# --------------------------------------------------------------------- python
def test_python_resolves_imports_instances_and_constants() -> None:
    model = PythonFrontend().parse(
        """
import os
import pandas as pd
from boto3 import client as mk
from pathlib import Path

BASE = os.getenv("DATA_DIR", "data")
TABLE = "ref.fx"

def run(day, out="out/default.csv"):
    s3 = mk("s3")
    s3.get_object(Bucket="lake", Key=f"px/{day}.csv")
    df = pd.read_csv(os.path.join(BASE, "prices", "eod.csv"))
    pd.read_sql("SELECT * FROM " + TABLE, con)
    Path(BASE) / "x.parquet"
    open(out, "w")
    "{}/{}.json".format(BASE, day)
""",
        "x.py",
    )
    assert _call(model, "get_object").callee == "boto3.client().get_object"
    read_csv = _call(model, "read_csv")
    assert read_csv.callee == "pandas.read_csv"
    assert read_csv.argument(position=0).value == "data/prices/eod.csv"  # type: ignore[union-attr]
    assert _call(model, "read_sql").argument(position=0).value == "SELECT * FROM ref.fx"  # type: ignore[union-attr]
    key = _call(model, "get_object").argument(keyword="Key")
    assert key is not None and key.value == "px/{day}.csv" and not key.static
    assert _call(model, "open").argument(position=0).value == "out/default.csv"  # type: ignore[union-attr]
    assert _call(model, "format").callee == "str.format"


def test_python_emits_dataflow_events() -> None:
    model = PythonFrontend().parse(
        "def f(path):\n    df = load(path)\n    return df\n\nclass C:\n    def m(self):\n        self.x = f('a')\n",
        "x.py",
    )
    assert [f.scope for f in model.functions] == ["f", "C.m"]
    assert model.functions[0].params == ("path",)
    assert model.functions[1].is_method
    assert {a.targets for a in model.assignments} == {("df",), ("self.x",)}
    assert model.returns[0].names == frozenset({"df"})
    load = _call(model, "load")
    assert load.names == frozenset({"path"})


def test_python_skips_docstrings_and_reports_syntax_errors() -> None:
    model = PythonFrontend().parse('"""SELECT * FROM docs"""\nx = "s3://bucket/key"\n', "x.py")
    assert [lit.value for lit in model.literals] == ["s3://bucket/key"]
    with pytest.raises(FrontendError):
        PythonFrontend().parse("print 'python 2'", "old.py")


# -------------------------------------------------------------------- lexical
def test_lexer_handles_comments_strings_and_escapes() -> None:
    tokens = tokenize('// a "fake" string\nx = "real \\"quoted\\""; /* "nope" */', profile_for("java"))
    strings = [t.text for t in tokens if t.kind == "string"]
    assert strings == ['"real \\"quoted\\""']
    assert literal_body(strings[0]) == 'real "quoted"'


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("new SqlCommand", "SqlCommand"),
        ("conn.Query<Trade>", "conn.Query"),
        ("sqlx::query_as!", "sqlx.query_as"),
        ("$pdo->query", "$pdo.query"),
        ("client?.send", "client.send"),
        ("await axios.post<T>", "axios.post"),
    ],
)
def test_normalize_callee(raw: str, expected: str) -> None:
    assert normalize_callee(raw) == expected


@pytest.mark.parametrize(
    ("token", "body"),
    [('"""multi\nline"""', "multi\nline"), ('r#"raw "x""#', 'raw "x"'), ('@"C:\\a""b"', 'C:\\a"b'),
     ('s"scala $x"', "scala $x"), ("`tpl`", "tpl"), ('R"(cpp)"', "cpp")],
)  # fmt: skip
def test_literal_body(token: str, body: str) -> None:
    assert literal_body(token) == body


def test_lexical_constants_concatenation_and_wrappers() -> None:
    model = LexicalFrontend("java").parse(
        """
class A {
  private static final String SQL = "SELECT a FROM t " +
      "WHERE b = ?";
  void f() {
    stmt.executeQuery(SQL);
    Files.readString(Paths.get("/data", "ref", "x.csv"));
    consumer.subscribe(Arrays.asList("t1", "t2"));
    spark.read().format("csv").option("h", "true").load("s3://b/k");
  }
}""",
        "A.java",
    )
    assert _call(model, "executeQuery").arguments[0].value == "SELECT a FROM t WHERE b = ?"
    assert _call(model, "readString").arguments[0].value == "/data/ref/x.csv"
    assert _call(model, "subscribe").arguments[0].values == ("t1", "t2")
    load = _call(model, "load")
    assert load.callee == "spark.read().format().option().load"
    assert load.receiver_arguments[0].value == "h"


def test_lexical_keywords_objects_and_templates() -> None:
    model = LexicalFrontend("typescript").parse(
        'fetch(`https://h/${id}/x`, { method: "POST" });\nconst r = sql`SELECT * FROM t`;\n@Table(name = "orders")\n',
        "a.ts",
    )
    fetch = _call(model, "fetch")
    assert fetch.arguments[0].value == "https://h/{id}/x"
    assert fetch.argument(keyword="method").value == "POST"  # type: ignore[union-attr]
    assert _call(model, "sql").arguments[0].value == "SELECT * FROM t"
    assert _call(model, "@Table").argument(keyword="name").value == "orders"  # type: ignore[union-attr]


def test_lexical_assignments_inside_callbacks_and_go_composites() -> None:
    js = LexicalFrontend("javascript").parse(
        'app.get("/x", (req, res) => { const q = "SELECT 1 FROM t"; db.query(q); });', "a.js"
    )
    assert _call(js, "db.query").arguments[0].value == "SELECT 1 FROM t"
    go = LexicalFrontend("go").parse(
        'out, _ := svc.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k")})', "a.go"
    )
    composite = _call(go, "GetObjectInput")
    assert composite.argument(keyword="Bucket").value == "b"  # type: ignore[union-attr]
    assert composite.argument(keyword="Key").value == "k"  # type: ignore[union-attr]


def test_lexical_taint_events() -> None:
    model = LexicalFrontend("scala").parse(
        'val df = spark.read.parquet("a")\nval j = df.join(other)\nj.write.saveAsTable("t")\n', "a.scala"
    )
    targets = [a.targets[0] for a in model.assignments]
    assert targets == ["df", "j"]
    assert "df" in _call(model, "join").names
    assert "j" in _call(model, "saveAsTable").names


# ---------------------------------------------------------------- tree-sitter
needs_treesitter = pytest.mark.skipif(not treesitter_available("java"), reason="tree-sitter grammars not installed")


@needs_treesitter
@pytest.mark.treesitter
@pytest.mark.parametrize(
    ("language", "source", "callee", "value"),
    [
        ("java", 'class A { void f() { s.executeQuery("SELECT 1 FROM t"); } }', "s.executeQuery", "SELECT 1 FROM t"),
        ("typescript", 'await axios.get<T>("https://h/x");', "axios.get", "https://h/x"),
        ("go", 'package m\nfunc f() { db.Query("SELECT a FROM b") }', "db.Query", "SELECT a FROM b"),
        ("csharp", 'class A { void F() { var c = new SqlCommand("SELECT 1 FROM t", conn); } }', "SqlCommand",
         "SELECT 1 FROM t"),
        ("rust", 'fn main() { sqlx::query("SELECT 1 FROM a"); }', "sqlx.query", "SELECT 1 FROM a"),
        ("ruby", 'conn.exec("SELECT * FROM t")', "conn.exec", "SELECT * FROM t"),
        ("php", '<?php $pdo->query("SELECT * FROM u");', "$pdo.query", "SELECT * FROM u"),
        ("scala", 'object A { spark.read.parquet("s3://b/k") }', "spark.read.parquet", "s3://b/k"),
        ("kotlin", 'fun f() { stmt.executeQuery("SELECT * FROM k") }', "stmt.executeQuery", "SELECT * FROM k"),
    ],
)  # fmt: skip
def test_treesitter_call_sites(language: str, source: str, callee: str, value: str) -> None:
    model = TreeSitterFrontend(language).parse(source, "x")
    call = _call(model, callee.rsplit(".", 1)[-1])
    assert call.callee == callee
    assert call.arguments[0].value == value


@needs_treesitter
@pytest.mark.treesitter
def test_treesitter_constants_composites_and_lists() -> None:
    java = TreeSitterFrontend("java").parse(
        'class A { static final String Q = "SELECT a FROM t"; void f() { s.executeQuery(Q); '
        'c.subscribe(Arrays.asList("x", "y")); } }',
        "A.java",
    )
    assert _call(java, "executeQuery").arguments[0].value == "SELECT a FROM t"
    assert _call(java, "subscribe").arguments[0].values == ("x", "y")
    go = TreeSitterFrontend("go").parse(
        'package m\nfunc f() { x := &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k")} }', "a.go"
    )
    composite = _call(go, "GetObjectInput")
    assert composite.argument(keyword="Bucket").value == "b"  # type: ignore[union-attr]


@needs_treesitter
@pytest.mark.treesitter
def test_typescript_functions_are_scopes_named_as_they_are_called() -> None:
    model = TreeSitterFrontend(Language.TYPESCRIPT).parse(
        """
export const usersApi = {
  list: () => api.get("/users"),
  admin: { remove: async (id: number) => api.delete(`/users/${id}`) },
} as const;
const load = async () => { await api.get("/load"); };
function plain() { api.get("/plain"); }
class Store { fetch() { api.get("/fetch"); } save = () => api.put("/save"); }
api.get("/module");
rows.map(() => api.get("/callback"));
""",
        "client.ts",
    )
    scopes = {a.value: c.scope for c in model.calls for a in c.arguments if a.value and a.value.startswith("/")}
    assert scopes == {
        "/users": "usersApi.list", "/users/{id}": "usersApi.admin.remove", "/load": "load", "/plain": "plain",
        "/fetch": "Store.fetch", "/save": "Store.save", "/module": "<module>", "/callback": "<module>",
    }  # fmt: skip


@needs_treesitter
@pytest.mark.treesitter
def test_text_an_interface_shows_is_no_literal_of_the_code() -> None:
    model = TreeSitterFrontend(Language.TYPESCRIPT).parse(
        """const a = <Input placeholder="s3://bucket/key" aria-label={"data/x.csv"} src="data/real.csv" />;""", "a.tsx"
    )
    values = {literal.value for literal in model.literals}
    assert "data/real.csv" in values and not {"s3://bucket/key", "data/x.csv"} & values


def test_treesitter_unavailable_language_raises() -> None:
    with pytest.raises(FrontendError):
        TreeSitterFrontend("matlab")
