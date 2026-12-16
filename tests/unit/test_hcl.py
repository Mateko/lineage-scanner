"""HCL parser and Terraform evaluation."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lineage_scanner.analysis.iac.hcl import (
    Call,
    Conditional,
    ForExpr,
    GetAttr,
    Index,
    Literal,
    ObjectExpr,
    Raw,
    Splat,
    Template,
    TemplateFor,
    TemplateIf,
    TupleExpr,
    Variable,
    parse,
    parse_template,
)
from lineage_scanner.analysis.iac.terraform import (
    Evaluator,
    TerraformIndex,
    Unknown,
    digest,
    is_terraform_file,
    render,
    resources,
)


def _expr(source: str) -> object:
    return parse(f"x = {source}\n").attributes["x"].expr


# ------------------------------------------------------------------ parser


def test_body_attributes_blocks_and_comments() -> None:
    body = parse(
        '# comment\n'
        'resource "aws_s3_bucket" raw { # trailing\n'
        '  bucket = "raw" // also a comment\n'
        '  /* block\n comment */ acl = "private"\n'
        '  versioning { enabled = true }\n'
        '}\n'
        'locals {\n  a = 1\n}\n'
    )  # fmt: skip
    resource, local_block = body.blocks
    assert (resource.type, resource.labels, resource.line) == ("resource", ("aws_s3_bucket", "raw"), 2)
    assert {k: a.expr for k, a in resource.body.attributes.items()} == {
        "bucket": Literal("raw"), "acl": Literal("private"),
    }  # fmt: skip
    assert resource.body.attributes["acl"].line == 5
    assert resource.body.blocks[0].body.attributes["enabled"].expr == Literal(True)
    assert local_block.body.attributes["a"].expr == Literal(1)


def test_expressions() -> None:
    assert _expr('[for k, v in local.m : upper(k) if v != ""]') == ForExpr(
        "k", "v", GetAttr(Variable("local"), "m"), Call("upper", (Variable("k"),)),
        condition=_expr('v != ""'),  # type: ignore[arg-type]
    )  # fmt: skip
    grouped = _expr("{for t in var.tables : t.dataset => t.name...}")
    assert isinstance(grouped, ForExpr) and grouped.group and grouped.result_key == GetAttr(Variable("t"), "dataset")
    assert _expr('var.env == "prod" ? 1 : 2') == Conditional(
        _expr('var.env == "prod"'),
        Literal(1),
        Literal(2),  # type: ignore[arg-type]
    )
    assert _expr("aws_s3_bucket.b[*].id") == Splat(GetAttr(Variable("aws_s3_bucket"), "b"),
                                                   GetAttr(Variable("*"), "id"))  # fmt: skip
    assert _expr("aws_s3_bucket.b.0.id") == GetAttr(Index(GetAttr(Variable("aws_s3_bucket"), "b"), Literal(0)), "id")
    assert _expr('{ a = 1, "b" : [2,\n 3] }') == ObjectExpr(
        ((Literal("a"), Literal(1)), (Literal("b"), TupleExpr((Literal(2), Literal(3)))))
    )
    assert _expr("provider::aws::arn_parse(x)") == Call("provider::aws::arn_parse", (Variable("x"),))
    assert _expr('"${var.x}"') == GetAttr(Variable("var"), "x")  # a lone interpolation is its value


def test_templates_and_heredocs() -> None:
    body = parse(
        'a = "pre-${var.x}-$${literal}-%%{also}"\n'
        "q = <<-SQL\n"
        "    SELECT 1\n"
        "      FROM t\n"
        "    SQL\n"
        "plain = <<EOT\nno interpolation\nEOT\n"
        'after = "ok"\n'
    )  # fmt: skip
    assert body.attributes["a"].expr == Template(("pre-", GetAttr(Variable("var"), "x"), "-${literal}-%{also}"), 1)
    assert body.attributes["q"].expr == Template(("SELECT 1\n  FROM t\n",), 3)  # values end with a newline
    assert body.attributes["plain"].expr == Template(("no interpolation\n",), 7)
    assert body.attributes["after"].expr == Literal("ok")
    directives = parse_template("%{ if x }yes%{ else }no%{ endif }%{ for t in ts }${t},%{ endfor }")
    assert isinstance(directives, Template)
    first, second = directives.parts
    assert first == TemplateIf(Variable("x"), ("yes",), ("no",))
    assert second == TemplateFor(None, "t", Variable("ts"), (Variable("t"), ","))


def test_parser_recovers_from_broken_lines() -> None:
    body = parse('a = ??? nonsense\nb = "ok"\nresource "x" "y" {\n  c = [1,\n}\nd = 2\n')
    assert isinstance(body.attributes["a"].expr, Raw)
    assert body.attributes["b"].expr == Literal("ok")
    assert body.attributes["d"].expr == Literal(2)
    assert parse('}}}{{{ "unterminated') is not None


# ------------------------------------------------------------------ evaluation


def _module(tmp_path: Path, files: dict[str, str]) -> TerraformIndex:
    for name, content in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(content)
    return TerraformIndex.build(tmp_path, [(n, c) for n, c in files.items() if is_terraform_file(n)])


def _value(index: TerraformIndex, source: str, directory: str = "m") -> object:
    return Evaluator(index, directory).evaluate(parse(f"x = {source}\n").attributes["x"].expr)


def test_module_symbols_across_files(tmp_path: Path) -> None:
    index = _module(tmp_path, {
        "m/variables.tf": 'variable "env" { default = "dev" }\nvariable "project" {}\n',
        "m/terraform.tfvars": 'env = "prod"\n',
        "m/prod.tfvars": 'env = "ignored"\n',  # only auto-loaded files count
        "m/main.tf": 'locals { dataset = "mart_${var.env}" }\n'
                     'resource "google_bigquery_dataset" "d" { dataset_id = local.dataset }\n'
                     'resource "aws_s3_bucket" "b" {\n  count = 2\n  bucket = "raw-${count.index}"\n}\n'
                     'resource "google_bigquery_table" "t" {\n  for_each = toset(["a", "b"])\n'
                     '  table_id = "t_${each.key}"\n  dataset_id = google_bigquery_dataset.d.dataset_id\n}\n',
    })  # fmt: skip
    assert _value(index, "google_bigquery_dataset.d.dataset_id") == "mart_prod"
    assert _value(index, "aws_s3_bucket.b[1].bucket") == "raw-1"
    assert _value(index, 'google_bigquery_table.t["b"].table_id') == "t_b"
    assert _value(index, "var.project") == Unknown("var.project")
    assert render(_value(index, '"${var.project}.${local.dataset}"')) == "{var.project}.mart_prod"
    assert _value(index, "aws_s3_bucket.b[0].arn") == Unknown("aws_s3_bucket.b.0.arn")
    assert _value(index, "local.dataset", directory="other") == Unknown("local.dataset")


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ('format("%s.%s", var.missing, "t")', "{var.missing}.t"),
        ('join("-", ["a", "b"])', "a-b"),
        ('jsondecode(jsonencode({ a = [1, 2] }))["a"][1]', 2),
        ('lookup({ a = 1 }, "b", 3)', 3),
        ("merge({ a = 1 }, { b = 2 })", {"a": 1, "b": 2}),
        ('replace("a-b-c", "/-(.)/", "_$1")', "a_b_c"),
        ('coalesce("", var.missing, "x")', "x"),
        ('try(var.missing.attr, "fallback")', "fallback"),
        ("[for i in range(3) : i * 2 if i > 0]", [2, 4]),
        ('{for k, v in { a = "x", b = "y" } : v => k}', {"x": "a", "y": "b"}),
        ('{for s in ["a", "b", "a"] : s => s...}', {"a": ["a", "a"], "b": ["b"]}),
        ('length(split(",", "a,b,c"))', 3),
        ("!false && 1 < 2", True),
        ("upper(var.missing)", "{VAR.MISSING}"),
        ("unknown_function(1)", Unknown("unknown_function()")),
    ],
)
def test_functions_and_operators(tmp_path: Path, source: str, expected: object) -> None:
    assert _value(_module(tmp_path, {"m/main.tf": ""}), source) == expected


def test_files_are_read_inside_the_repository_only(tmp_path: Path) -> None:
    (tmp_path / "secret.txt").write_text("outside")
    root = tmp_path / "repo"
    index = _module(root, {
        "m/main.tf": "", "m/schemas/a.json": json.dumps([{"name": "x"}]), "m/schemas/b.json": "[]",
        "m/sql/q.sql.tpl": "SELECT * FROM ${table}",
    })  # fmt: skip
    assert _value(index, 'jsondecode(file("${path.module}/schemas/a.json"))[0]["name"]') == "x"
    assert _value(index, 'file("schemas/a.json")') == json.dumps([{"name": "x"}])  # relative to the module
    assert _value(index, 'fileset(path.module, "schemas/*.json")') == ["schemas/a.json", "schemas/b.json"]
    assert _value(index, 'templatefile("sql/q.sql.tpl", { table = "t" })') == "SELECT * FROM t"
    assert isinstance(_value(index, 'file("../../secret.txt")'), Unknown)
    assert isinstance(_value(index, 'file("/etc/hostname")'), Unknown)


def test_resources_dynamic_blocks_and_digests(tmp_path: Path) -> None:
    source = (
        'variable "columns" { default = [{ name = "a" }, { name = "b" }] }\n'
        'resource "aws_glue_catalog_table" "t" {\n'
        '  name = "t"\n'
        '  storage_descriptor {\n'
        '    dynamic "columns" {\n'
        '      for_each = var.columns\n'
        '      iterator = col\n'
        '      content { name = col.value.name }\n'
        '    }\n'
        '    columns { name = "c" }\n'
        '  }\n'
        '}\n'
        'data "aws_s3_bucket" "b" { bucket = "x" }\n'
    )  # fmt: skip
    index = _module(tmp_path, {"main.tf": source})
    found = list(resources(parse(source), Evaluator(index, "")))
    assert [r.address for r in found] == ["aws_glue_catalog_table.t", "data.aws_s3_bucket.b"]
    storage = found[0].node.block("storage_descriptor")
    assert storage is not None
    assert [c.text("name") for c in storage.blocks("columns")] == ["c", "a", "b"]
    assert index.symbol("", "data.aws_s3_bucket.b") == {"bucket": "x"}
    assert digest({"a": Unknown("x")}) == digest({"a": Unknown("x")}) != digest({"a": Unknown("y")})
