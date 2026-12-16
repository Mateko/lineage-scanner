"""Terraform module calls: instances, arguments, outputs, type conversion; extraction, schemas and the cache."""

from __future__ import annotations

import pickle
from pathlib import Path
from textwrap import dedent

from lineage_scanner.analysis.iac.hcl import parse
from lineage_scanner.analysis.iac.terraform import (
    Evaluator,
    ModuleInstance,
    TerraformIndex,
    Unknown,
    is_terraform_file,
    resources,
)
from lineage_scanner.cache import Recorder, verify
from lineage_scanner.cache.trace import TracedTerraform
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.models import UNIT_ATTRIBUTE
from lineage_scanner.facts import RepositoryFacts
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

LAKE = """
    variable "env" {}
    variable "owner" {
      type     = string
      default  = "quant"
      nullable = false
    }
    variable "tables" {
      type = map(object({
        format  = optional(string, "parquet")
        columns = optional(list(object({ name = string, type = optional(string, "string") })), [])
      }))
      default = {}
    }
    resource "aws_s3_bucket" "raw" {
      bucket = "raw-${var.env}"
    }
    resource "aws_glue_catalog_table" "t" {
      for_each      = var.tables
      database_name = "lake_${var.env}"
      name          = "${each.key}_${each.value.format}"
      storage_descriptor {
        location = "s3://${aws_s3_bucket.raw.bucket}/${each.key}/"
        dynamic "columns" {
          for_each = each.value.columns
          content {
            name = columns.value.name
            type = columns.value.type
          }
        }
      }
    }
    module "catalog" {
      source = "./catalog"
      bucket = aws_s3_bucket.raw.bucket
    }
    output "bucket" {
      value = aws_s3_bucket.raw.bucket
    }
    output "archive" {
      value = module.catalog.archive
    }
"""

CATALOG = """
    variable "bucket" {}
    resource "aws_s3_bucket" "archive" {
      bucket = "${var.bucket}-archive"
    }
    output "archive" {
      value = aws_s3_bucket.archive.bucket
    }
"""

PROD = """
    module "lake" {
      source = "../../modules/lake"
      env    = "prod"
      owner  = null
      tables = {
        trades = { columns = [{ name = "px", type = "double" }, { name = "qty" }] }
        quotes = { format = "csv" }
      }
    }
    module "region" {
      source   = "../../modules/lake"
      for_each = toset(["eu", "us"])
      env      = "prod-${each.key}"
    }
    module "vpc" {
      source = "terraform-aws-modules/vpc/aws"
    }
    resource "aws_s3_bucket" "copy" {
      bucket = "${module.lake.bucket}-copy"
    }
    resource "aws_s3_bucket" "regional" {
      for_each = module.region
      bucket   = "${each.value.archive}-${each.key}"
    }
"""

REPO = {
    "modules/lake/main.tf": LAKE,
    "modules/lake/catalog/main.tf": CATALOG,
    "modules/lake/terraform.tfvars": 'env = "ignored-in-a-child"\n',
    "envs/prod/main.tf": PROD,
    "envs/prod/terraform.tfvars": "",
    "envs/dev/main.tf": 'module "lake" {\n  source = "../../modules/lake"\n  env = "dev"\n  count = 1\n}\n',
}


def _write(root: Path, files: dict[str, str]) -> None:
    for relative, source in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")


def _index(root: Path, files: dict[str, str] = REPO) -> TerraformIndex:
    _write(root, files)
    terraform = [(n, (root / n).read_text()) for n in files if is_terraform_file(n)]
    return TerraformIndex.build(root, terraform)


def _scan(root: Path, **config: object) -> ScanResult:
    return Scanner(ScanConfig(load_plugins=False, workers=1, **config)).scan(root)  # type: ignore[arg-type]


# ------------------------------------------------------------------ evaluation


def test_called_directories_are_instantiated_by_every_call(tmp_path: Path) -> None:
    index = _index(tmp_path)
    assert [i.address for i in index.instances("modules/lake")] == [
        'module.lake[0]', "module.lake", 'module.region["eu"]', 'module.region["us"]',
    ]  # fmt: skip
    assert {i.root for i in index.instances("modules/lake")} == {"envs/dev", "envs/prod"}
    assert index.instances("envs/prod") == (ModuleInstance.root_of("envs/prod"),)  # nobody calls it: a root
    nested = [i.address for i in index.instances("modules/lake/catalog")]
    assert "module.lake.module.catalog" in nested
    assert 'module.region["us"].module.catalog' in nested


def test_arguments_outputs_and_type_conversion(tmp_path: Path) -> None:
    index = _index(tmp_path)
    lake = next(i for i in index.instances("modules/lake") if i.address == "module.lake")
    assert index.symbol(lake.key, "var.env") == "prod"
    assert index.symbol(lake.key, "var.owner") == "quant"  # null into a non-nullable variable: the default
    assert index.symbol(lake.key, "var.tables") == {
        "trades": {"format": "parquet", "columns": [{"name": "px", "type": "double"},
                                                    {"name": "qty", "type": "string"}]},
        "quotes": {"format": "csv", "columns": []},
    }  # fmt: skip
    assert index.symbol("envs/prod", "module.lake") == {"bucket": "raw-prod", "archive": "raw-prod-archive"}
    assert index.symbol("envs/prod", "aws_s3_bucket.copy") == {"bucket": "raw-prod-copy"}
    regional = index.symbol("envs/prod", "aws_s3_bucket.regional")
    assert regional == {"eu": {"bucket": "raw-prod-eu-archive-eu"}, "us": {"bucket": "raw-prod-us-archive-us"}}
    assert index.symbol("envs/prod", "module.vpc") == Unknown("module.vpc")  # registry modules stay unknown
    assert index.symbol("envs/dev", "module.lake") == [{"bucket": "raw-dev", "archive": "raw-dev-archive"}]
    # The directory itself still names its root instance: defaults, and its own tfvars.
    assert index.symbol("modules/lake", "var.env") == "ignored-in-a-child"


def test_instances_resolve_in_a_fresh_index_and_after_pickling(tmp_path: Path) -> None:
    index = _index(tmp_path)
    key = 'envs/prod\x1fmodule.region["us"].module.catalog'
    assert TerraformIndex.build(tmp_path, [(n, (tmp_path / n).read_text()) for n in REPO]).symbol(
        key, "var.bucket"
    ) == "raw-prod-us"  # fmt: skip
    shipped = pickle.loads(pickle.dumps(index))
    assert shipped.symbol(key, "var.bucket") == "raw-prod-us"
    assert shipped.symbol("envs/prod\x1fmodule.nothing", "var.bucket") == Unknown("var.bucket")


def test_resources_of_a_call_are_addressed_below_the_module(tmp_path: Path) -> None:
    index = _index(tmp_path)
    body = parse((tmp_path / "modules/lake/main.tf").read_text())
    found = {
        (r.address, r.node.text("bucket") or r.node.text("name"))
        for module in index.instances("modules/lake")
        for r in resources(body, Evaluator(index, module))
    }
    assert ("module.lake.aws_s3_bucket.raw", "raw-prod") in found
    assert ('module.lake.aws_glue_catalog_table.t["quotes"]', "quotes_csv") in found
    assert ('module.region["eu"].aws_s3_bucket.raw', "raw-prod-eu") in found
    # The region calls pass no tables: Terraform creates none, so nothing is declared for them.
    assert not any(a.startswith('module.region["eu"].aws_glue') for a, _ in found)
    paths = Evaluator(index, index.instances("modules/lake/catalog")[0]).evaluate(
        parse("x = path\n").attributes["x"].expr
    )  # fmt: skip
    assert paths == {"module": "modules/lake/catalog", "root": "envs/dev", "cwd": "envs/dev"}


def test_cycles_and_unreachable_callers_fall_back_to_root_modules(tmp_path: Path) -> None:
    index = _index(tmp_path, {
        "a/main.tf": 'module "b" {\n  source = "../b"\n}\nresource "aws_s3_bucket" "x" { bucket = "a" }\n',
        "b/main.tf": 'module "a" {\n  source = "../a"\n}\n',
        "c/main.tf": 'module "self" {\n  source = "./"\n}\nmodule "out" {\n  source = "../../outside"\n}\n',
    })  # fmt: skip
    assert index.instances("a") == (ModuleInstance.root_of("a"),)
    assert index.instances("c") == (ModuleInstance.root_of("c"),)
    assert index.symbol("c", "module.out") == Unknown("module.out")


# ------------------------------------------------------------------ extraction and schemas


def test_scan_names_the_datasets_each_call_deploys(tmp_path: Path) -> None:
    _write(tmp_path, REPO)
    result = _scan(tmp_path)
    datasets = set(result.graph.datasets)
    assert {
        "s3://raw-prod/", "s3://raw-dev/", "s3://raw-prod-eu/", "s3://raw-prod-us/", "s3://raw-prod-copy/",
        "s3://raw-prod-archive/", "s3://raw-prod-eu-archive-eu/", "glue://lake_prod.trades_parquet",
        "glue://lake_prod.quotes_csv",
    } <= datasets  # fmt: skip
    assert not any("{var.env}" in d for d in datasets)  # every module directory is called: no templates
    edges = {(f.source.id, f.target.id) for f in result.graph.flows}
    assert ("s3://raw-prod/trades", "glue://lake_prod.trades_parquet") in edges
    raw = [a for a in result.graph.accesses if a.dataset.id == "s3://raw-prod-eu/"]
    assert {a.location.path for a in raw} == {"modules/lake/main.tf"}
    assert {a.attributes.get("terraform_root_module") for a in raw} == {"envs/prod"}
    assert {a.attributes.get("terraform_address") for a in raw} == {'module.region["eu"].aws_s3_bucket.raw'}
    assert {a.attributes.get(UNIT_ATTRIBUTE) for a in raw} == {'envs/prod:module.region["eu"].aws_s3_bucket.raw'}
    trades = result.catalog.lookup("lake_prod.trades_parquet")
    assert trades is not None
    assert trades.columns == ("px", "qty")


def test_a_new_call_invalidates_the_called_module(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _write(root, REPO)
    _scan(root, cache=True, cache_dir=cache)
    _write(root, {"envs/stage/main.tf": 'module "lake" {\n  source = "../../modules/lake"\n  env = "stage"\n}\n'})
    result = _scan(root, cache=True, cache_dir=cache)
    assert result.cache is not None
    assert result.cache.extracted == 3  # the new root module, and the two modules it instantiates
    assert {"s3://raw-stage/", "s3://raw-stage-archive/"} <= set(result.graph.datasets)


def test_traces_record_the_instances_of_a_module(tmp_path: Path) -> None:
    index = _index(tmp_path)
    recorder = Recorder()
    symbols = TracedTerraform(index, recorder)
    assert len(symbols.instances("modules/lake/catalog")) == 4
    trace = recorder.take()
    assert [fact for fact, _, _ in trace] == ["terraform-instances"]
    assert verify(trace, RepositoryFacts(terraform=index))
    fewer = _index(tmp_path / "fewer", {k: v for k, v in REPO.items() if k != "envs/dev/main.tf"})
    assert not verify(trace, RepositoryFacts(terraform=fewer))


def test_type_conversion_feature_flags_and_labels(tmp_path: Path) -> None:
    index = _index(tmp_path, {
        "m/main.tf": """
            variable "port" {
              type = string
            }
            variable "size" {
              type = number
            }
            variable "on" {
              type = bool
            }
            variable "pair" {
              type = tuple([object({ a = optional(string, "x") }), string])
            }
            variable "flag" {}
            variable "prefix" {}
            resource "aws_s3_bucket" "b" {
              count  = 0
              bucket = "b"
            }
            locals {
              enabled  = var.flag ? "on" : ""
              disabled = var.flag ? null : "off"
              same     = var.flag ? "x" : "x"
              named    = var.prefix == null ? "a" : "b"
              negated  = !var.flag ? "a" : "b"
            }
            output "none" {
              value = aws_s3_bucket.b
            }
        """,
        "root/main.tf": """
            module "m" {
              source = "../m"
              port   = 5432
              size   = "1.5"
              on     = "true"
              pair   = [{}, 1, "extra"]
            }
            module "git" {
              source = "git::https://example.com/m.git"
            }
            module "computed" {
              source = var.where
            }
        """,
    })  # fmt: skip
    (m,) = index.instances("m")
    assert [index.symbol(m.key, f"var.{n}") for n in ("port", "size", "on", "pair")] == [
        "5432", 1.5, True, [{"a": "x"}, "1", "extra"],
    ]  # fmt: skip
    assert [index.symbol(m.key, f"local.{n}") for n in ("enabled", "disabled", "same")] == ["on", "off", "x"]
    assert index.symbol(m.key, "local.named") == Unknown("var.prefix")
    assert index.symbol(m.key, "local.negated") == Unknown("var.flag")
    assert index.symbol("root", "module.m") == {"none": []}  # count = 0 in a called instance: no instances
    assert index.symbol("root", "module.git") == Unknown("module.git")
    assert index.symbol("root", "module.computed") == Unknown("module.computed")
    assert index.symbol("root", "module.missing") == Unknown("module.missing")
    assert index.symbol("root\x1fmodule.missing", "var.port") == Unknown("var.port")


def test_cyclic_calls_are_not_instantiated_below_a_root(tmp_path: Path) -> None:
    index = _index(tmp_path, {
        "root/main.tf": 'module "a" {\n  source = "../a"\n}\n',
        "a/main.tf": 'module "b" {\n  source = "../b"\n}\nmodule "again" {\n  source = "./"\n}\n'
                     'resource "aws_s3_bucket" "x" { bucket = "a" }\n',
        "b/main.tf": 'module "a" {\n  source = "../a"\n}\n',
    })  # fmt: skip
    assert [i.address for i in index.instances("a")] == ["module.a"]
    assert [i.address for i in index.instances("b")] == ["module.a.module.b"]
