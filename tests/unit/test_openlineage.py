"""What the OpenLineage events say beyond the standard facets, and reading them back as schemas."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from lineage_scanner.cli.app import app
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain import table_names
from lineage_scanner.exporters.base import ExportContext
from lineage_scanner.exporters.openlineage import OpenLineageExporter
from lineage_scanner.pipeline.scanner import Scanner

ROOT = Path(__file__).parents[2]
CASES = json.loads((ROOT / "spec" / "naming-cases.json").read_text())
PG = "postgres://db:5432"


@pytest.mark.parametrize("case", CASES["resolve"], ids=str)
def test_names_resolve_as_in_the_other_tools(case: dict) -> None:
    assert table_names.resolve_name(case["name"], case["known"]) == case["resolved"]


@pytest.mark.parametrize("case", CASES["short"], ids=str)
def test_short_names_are_those_of_the_other_tools(case: dict) -> None:
    assert table_names.short_name(case["namespace"], case["name"]) == case["short"]


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "shop"
    repo.mkdir()
    (repo / "schema.sql").write_text(
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, email TEXT NOT NULL);\n"
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT REFERENCES customers(id));\n"
    )
    (repo / "load.sql").write_text("INSERT INTO report SELECT o.id, o.customer_id FROM orders o;\n")
    return repo


def _events(repo: Path, **config: object) -> list[dict]:
    result = Scanner(ScanConfig(workers=1, **config)).scan(repo)
    return OpenLineageExporter().events(result.graph, ExportContext(root=str(repo), project="shop"))


def _ddl(path: Path, *names: str) -> Path:
    fields = [{"name": "id", "type": "bigint"}, {"name": "customer_id", "type": "bigint"}]
    rules = {"primaryKey": ["id"], "fields": [{"name": "id", "nullable": False}]}
    events = [
        {"dataset": {"namespace": PG, "name": n, "facets": {"schema": {"fields": fields}, "ddl_constraints": rules}}}
        for n in names
    ]
    path.write_text("".join(json.dumps(e) + "\n" for e in events))
    return path


def test_evidence_of_a_job(tmp_path: Path) -> None:
    event = next(e for e in _events(_repo(tmp_path)) if e.get("job", {}).get("name") == "load.sql")
    evidence = event["job"]["facets"]["lineageScanner_evidence"]
    read = next(a for a in evidence["accesses"] if a["name"] == "orders")
    assert (read["mode"], read["line"], evidence["language"]) == ("read", 1, "sql") and read["confidence"] > 0.5
    assert [(f["source"]["name"], f["target"]["name"]) for f in evidence["flows"]] == [("orders", "report")]


def test_keys_of_tables(tmp_path: Path) -> None:
    datasets = [d for e in _events(_repo(tmp_path)) for d in (*e.get("inputs", ()), *e.get("outputs", ()))]
    orders = next(d for d in datasets if d["name"] == "orders" and "ddl_constraints" in d["facets"])
    rules = orders["facets"]["ddl_constraints"]
    assert rules["primaryKey"] == ["id"] and rules["complete"] is False, "code may know only some columns"


def test_a_harvested_file_completes_the_names_of_tables(tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    ddl = _ddl(tmp_path / "ddl.ndjson", "shop.sales.orders", "shop.sales.report", "shop.old.report")
    event = next(e for e in _events(repo, schema_files=(ddl,)) if e.get("job", {}).get("name") == "load.sql")
    assert [(d["namespace"], d["name"]) for d in event["inputs"]] == [(PG, "shop.sales.orders")]
    assert [(d["namespace"], d["name"]) for d in event["outputs"]] == [("warehouse", "report")], "two could be meant"
    lineage = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert lineage["id"]["inputFields"][0]["name"] == "shop.sales.orders"


def test_scan_writes_events_and_warns_of_the_old_format(tmp_path: Path) -> None:
    repo, out = _repo(tmp_path), tmp_path / "out"
    runner = CliRunner()
    assert runner.invoke(app, ["scan", str(repo), "-o", str(out), "-q"]).exit_code == 0
    assert sorted(p.name for p in out.iterdir()) == ["lineage.html", "lineage.json", "lineage.ndjson"]
    old = runner.invoke(app, ["scan", str(repo), "-o", str(out), "-q", "-f", "entitix"])
    assert old.exit_code == 0 and "deprecated" in old.output


def test_emit_sends_the_file_as_it_is_in_one_request(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, out = _repo(tmp_path), tmp_path / "out"
    runner = CliRunner()
    runner.invoke(app, ["scan", str(repo), "-o", str(out), "-q"])
    sent = []

    class Answer:
        status = 201

        def __enter__(self) -> Answer:
            return self

        def __exit__(self, *_: object) -> None: ...

    def urlopen(request: object, timeout: float) -> Answer:
        sent.append((request.full_url, json.loads(request.data)))  # type: ignore[attr-defined]
        return Answer()

    monkeypatch.setattr("urllib.request.urlopen", urlopen)
    url = "http://entitix.test/api/organizations/1/openlineage"
    result = runner.invoke(app, ["emit", str(out / "lineage.ndjson"), "--url", url, "--batch"])
    lines = [json.loads(line) for line in (out / "lineage.ndjson").read_text().splitlines()]
    assert result.exit_code == 0 and sent == [(f"{url}/api/v1/lineage/batch", lines)]
