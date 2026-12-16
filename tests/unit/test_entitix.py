from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

from lineage_scanner.domain.graph import LineageGraph, LineageGraphBuilder
from lineage_scanner.domain.models import (
    DATASET_LEVEL,
    Access,
    AccessMode,
    ColumnMapping,
    Dataset,
    DatasetKind,
    DatasetSchema,
    ExtractionResult,
    Flow,
    Job,
    SchemaField,
    SourceLocation,
    TransformationType,
)
from lineage_scanner.exporters import ExportContext, get_exporter
from lineage_scanner.exporters.entitix import WHOLE, WHOLE_TYPE, entitix_document
from tests.entitix_import import import_document

CONTEXT = ExportContext(project="proj", version="9.9.9")
TRADES = Dataset("warehouse", "raw.trades", DatasetKind.TABLE)
DESKS = Dataset("warehouse", "ref.desks", DatasetKind.TABLE)
PNL = Dataset("warehouse", "mart.pnl", DatasetKind.TABLE)
REPORT = Dataset("s3://lake", "reports/pnl.parquet", DatasetKind.OBJECT_STORE)
LATEST = Dataset("s3://lake", "reports/latest.parquet", DatasetKind.OBJECT_STORE)
TOPIC = Dataset("kafka", "pnl.v1", DatasetKind.STREAM)
PUBSUB = Dataset("pubsub", "projects/p/topics/pnl", DatasetKind.STREAM)
GRANTED = Dataset("s3://lake", "granted", DatasetKind.OBJECT_STORE)
DYNAMIC = Dataset("dynamic", "export.py:3:path", DatasetKind.FILE)

SQL = Job("proj", "sql/pnl.sql", "sql")
SCRIPT = Job("proj", "jobs/export.py", "python")
DAG = Job("proj", "eod", "python", path="dags/eod.py")
TRANSFORM = Job("proj", "eod.transform", "python", path="dags/eod.py", parent="eod")
PUBLISH = Job("proj", "eod.publish", "python", path="dags/eod.py", parent="eod", upstream=("eod.transform",))


def _flow(source: Dataset, target: Dataset, job: Job, *columns: ColumnMapping) -> Flow:
    return Flow(source, target, job, SourceLocation(job.source_path, 1), "test", 0.9, columns)


def _access(dataset: Dataset, mode: AccessMode, job: Job, confidence: float = 0.9, **attributes: str) -> Access:
    return Access(dataset, mode, job, SourceLocation(job.source_path, 2), "test", confidence, attributes=attributes)


def _graph(*results: ExtractionResult) -> LineageGraph:
    builder = LineageGraphBuilder(infer_cooccurrence=False)  # the flows of the test only
    for result in results:
        builder.add(result)
    return builder.build()


def _scan() -> LineageGraph:
    sql = ExtractionResult(
        SQL.name, "sql", [SQL], [_access(TRADES, AccessMode.READ, SQL)],
        [
            _flow(TRADES, PNL, SQL,
                  ColumnMapping("pnl", "qty", TransformationType.AGGREGATION),
                  ColumnMapping("qty_abs", "qty", TransformationType.TRANSFORMATION),
                  ColumnMapping("trade_date", "trade_date"),
                  ColumnMapping(DATASET_LEVEL, "trade_date", TransformationType.FILTER),
                  ColumnMapping(DATASET_LEVEL, "status", TransformationType.FILTER)),
            _flow(DESKS, PNL, SQL, ColumnMapping("desk", "name")),
        ],
    )  # fmt: skip
    dag = ExtractionResult(
        "dags/eod.py",
        "python",
        [DAG, TRANSFORM, PUBLISH],
        [],
        [_flow(PNL, REPORT, TRANSFORM), _flow(REPORT, TOPIC, PUBLISH), _flow(REPORT, LATEST, PUBLISH)],
    )
    script = ExtractionResult(
        SCRIPT.name, "python", [SCRIPT],
        [_access(PNL, AccessMode.READ, SCRIPT), _access(PUBSUB, AccessMode.WRITE, SCRIPT),
         _access(TRADES, AccessMode.READ_WRITE, SCRIPT), _access(GRANTED, AccessMode.REFERENCE, SCRIPT),
         _access(DYNAMIC, AccessMode.READ, SCRIPT)],
    )  # fmt: skip
    return _graph(sql, dag, script)


def _steps(document: dict[str, list[dict[str, Any]]], process: str) -> list[str]:
    (found,) = [p for p in document["processes"] if p["name"] == process]
    assert [s["order_index"] for s in found["steps"]] == list(range(len(found["steps"])))
    return [s["name"] for s in found["steps"]]


def test_the_scan_imports_into_entitix_without_losing_a_flow() -> None:
    imported = import_document(entitix_document(_scan(), CONTEXT))
    assert imported.errors == []
    assert not imported.skipped
    report, latest = (f"{d.id}.{WHOLE}" for d in (REPORT, LATEST))
    topic = f"pnl.v1.{WHOLE}"  # a topic by its name
    assert imported.flows == {
        ("raw.trades.qty", "mart.pnl.pnl"),
        ("raw.trades.qty", "mart.pnl.qty_abs"),
        ("raw.trades.trade_date", "mart.pnl.trade_date"),
        ("ref.desks.name", "mart.pnl.desk"),
        ("mart.pnl.*", report),
        (report, topic),
        (report, latest),
    }


def test_a_column_a_step_maps_to_several_targets_gets_a_step_per_target() -> None:
    document = entitix_document(_scan(), CONTEXT)
    assert _steps(document, "sql/pnl.sql · proj") == [
        "pnl.sql",
        "pnl.sql → mart.pnl.pnl",
        "pnl.sql → mart.pnl.qty_abs",
    ]
    assert _steps(document, "eod · proj") == [
        "eod",
        "transform",
        "publish",  # after the task it waits for
        "publish → pnl.v1",
        "publish → s3://lake/reports/latest.parquet",
    ]
    (process,) = [p for p in document["processes"] if p["name"] == "eod · proj"]
    split = process["steps"][3]
    assert split["description"] == "What publish writes to pnl.v1"
    assert split["step_metadata"] == {"job": "eod.publish", "path": "dags/eod.py", "language": "python",
                                      "target": "pnl.v1"}  # fmt: skip
    by_step = {(m["step_name"], m["source_column"], m["target_column"]) for m in document["mappings"]}
    assert ("pnl.sql", "name", "desk") in by_step  # a single target stays in the step


def test_a_filter_column_that_also_flows_is_mapped_once_into_its_target() -> None:
    mappings = entitix_document(_scan(), CONTEXT)["mappings"]
    reads = {(m["source_column"], m["target_table"], m["target_column"])
             for m in mappings if m["source_table"] == "raw.trades" and m["process_name"] == "sql/pnl.sql · proj"}  # fmt: skip
    assert reads == {
        ("trade_date", "mart.pnl", "trade_date"),
        ("status", "", ""),  # read by the filter only
        ("qty", "mart.pnl", "pnl"),
        ("qty", "mart.pnl", "qty_abs"),
    }


def test_reads_and_writes_no_flow_explains_are_uses_of_the_whole_dataset() -> None:
    imported = import_document(entitix_document(_scan(), CONTEXT))
    script = {(usage, column) for process, _, usage, column in imported.uses if process == "jobs/export.py · proj"}
    assert script == {
        ("READ", "mart.pnl.*"),
        ("WRITE", "projects/p/topics/pnl.*"),
        ("UPDATE", "raw.trades.*"),
    }, "references and dynamic datasets are left out"
    sql = {(usage, column) for process, _, usage, column in imported.uses if process == "sql/pnl.sql · proj"}
    assert ("READ", "raw.trades.*") not in sql, "a read a flow explains is not repeated"


def test_entities_columns_and_data_sources() -> None:
    document = entitix_document(_scan(), CONTEXT)
    entities = {e["name"]: e["entity_type"] for e in document["entities"]}
    assert entities == {
        "raw.trades": "TABLE", "ref.desks": "TABLE", "mart.pnl": "TABLE", REPORT.id: "FILE", LATEST.id: "FILE",
        "pnl.v1": "KAFKA_TOPIC", "projects/p/topics/pnl": "MESSAGE_QUEUE",
    }, "the store the script only names is no entity, nor the dataset named at runtime"  # fmt: skip
    columns = {(c["table_name"], c["name"]): c["data_type"] for c in document["columns"]}
    assert {("mart.pnl", "pnl"), ("mart.pnl", "*"), ("raw.trades", "status")} <= set(columns)
    assert {t for (_, name), t in columns.items() if name == WHOLE} == {WHOLE_TYPE}
    assert {t for (_, name), t in columns.items() if name != WHOLE} == {"UNKNOWN"}
    assert all(c["entity_id"] for c in document["columns"])
    assert {(s["name"], s["source_type"], s["host"]) for s in document["data_sources"]} == {
        ("warehouse", "DATABASE", None), ("s3://lake", "FILE_SYSTEM", "lake"),
        ("kafka", "KAFKA_CLUSTER", None), ("pubsub", "MQ_BROKER", None),
    }  # fmt: skip
    (system,), (project,) = document["systems"], document["projects"]
    assert (system["name"], project["name"], project["system_id"]) == ("proj", "proj", system["id"])
    assert "lineage-scanner 9.9.9" in project["description"]


def test_columns_are_the_declared_fields_with_their_types_then_the_lineage_columns() -> None:
    api = Dataset("https://svc.io", "/v1/pnl", DatasetKind.API)
    spec = Job("proj", "api/openapi.yaml", "yaml")
    graph = _graph(ExtractionResult(spec.name, "yaml", [spec], [_access(api, AccessMode.REFERENCE, spec)]))
    graph = replace(_scan(), datasets={**_scan().datasets, api.id: api}, accesses=[*_scan().accesses, *graph.accesses])
    graph = graph.with_schemas([
        DatasetSchema(PNL, (SchemaField("trade_date", "DATE", False, True), SchemaField("desk", "VARCHAR(64)", False),
                            SchemaField("note", "X" * 300, description="Free text")), "sql/ddl.sql"),
        DatasetSchema(api, (SchemaField("pnl", "decimal", True, description="P&L of the desk"),), "api/openapi.yaml"),
    ])  # fmt: skip
    document = entitix_document(graph, CONTEXT)
    columns = {(c["table_name"], c["name"]): c for c in document["columns"]}
    assert [name for table, name in columns if table == "mart.pnl"] == [
        "trade_date",
        "desk",
        "note",
        "pnl",
        "qty_abs",
        "*",
    ], "declared fields in their order, then other lineage columns, then the whole dataset"
    date, desk, note, pnl = (columns["mart.pnl", n] for n in ("trade_date", "desk", "note", "pnl"))
    assert (date["data_type"], date["is_nullable"], date["is_primary_key"]) == ("DATE", False, True)
    assert (desk["data_type"], desk["is_nullable"], desk["is_primary_key"]) == ("VARCHAR(64)", False, False)
    assert desk["description"] == "Declared in sql/ddl.sql, found by lineage-scanner 9.9.9"
    assert (len(note["data_type"]), note["description"]) == (100, "Free text"), "Entitix holds 100 characters"
    assert (pnl["data_type"], pnl["is_nullable"]) == ("UNKNOWN", True), "a column only lineage names"
    (endpoint,) = [c for c in document["columns"] if c["table_name"] == "svc.io"]
    assert endpoint | {"id": 0} == {
        "id": 0, "entity_id": endpoint["entity_id"], "schema": "", "table_name": "svc.io", "name": "/v1/pnl",
        "data_type": "HTTP", "is_primary_key": False, "is_nullable": True, "is_unique": False,
        "description": "https://svc.io/v1/pnl, found by lineage-scanner 9.9.9; fields: pnl decimal",
    }, "an endpoint a schema declares, and nobody calls: its fields are in its description"  # fmt: skip
    entity = next(e for e in document["entities"] if e["id"] == endpoint["entity_id"])
    assert entity["entity_type"] == "REST_API"
    imported = import_document(document)
    assert imported.errors == [] and not imported.skipped
    assert imported.created["columns"] == len(document["columns"])


def test_entities_are_named_as_their_systems_name_them() -> None:
    datasets = {
        Dataset("warehouse", "mart.pnl", DatasetKind.TABLE): "mart.pnl",
        Dataset("file", "data/prices.csv", DatasetKind.FILE): "data/prices.csv",
        Dataset("file", "/var/feed/fx.csv", DatasetKind.FILE): "/var/feed/fx.csv",
        Dataset("hdfs://nn", "/lake/ticks", DatasetKind.FILE): "hdfs://nn/lake/ticks",
        Dataset("kafka://broker:9092", "fills.v1", DatasetKind.STREAM): "fills.v1",
        Dataset("sqs", "orders-dlq", DatasetKind.QUEUE): "orders-dlq",
        Dataset("yfinance", "SPY", DatasetKind.MARKET_DATA): "yfinance · SPY",
        Dataset("s3://lake", "prices/latest.parquet", DatasetKind.OBJECT_STORE): "s3://lake/prices/latest.parquet",
        Dataset("kafka://fills.v1", "/", DatasetKind.STREAM): "kafka://fills.v1/",
    }
    job = Job("proj", "load.py", "python")
    accesses = [_access(d, AccessMode.READ, job) for d in datasets]
    document = entitix_document(_graph(ExtractionResult(job.name, "python", [job], accesses)), CONTEXT)
    named = {e["description"].split(", found by")[0]: e["name"] for e in document["entities"]}
    assert named == {d.id: name for d, name in datasets.items()}, "the URI stays in the description"
    assert [e["name"] for e in document["entities"]] == sorted(named.values())
    assert import_document(document).errors == []


def test_an_api_is_an_entity_whose_columns_are_its_endpoints() -> None:
    job = Job("proj", "ui/api.ts", "typescript")
    calls = [
        _access(Dataset("endpoint", "auth/login", DatasetKind.API), AccessMode.WRITE, job, http_method="POST"),
        _access(Dataset("endpoint", "/auth/me", DatasetKind.API), AccessMode.READ, job, http_method="GET"),
        _access(Dataset("endpoint", "users/{id}", DatasetKind.API), AccessMode.READ, job, http_method="get"),
        _access(Dataset("endpoint", "users/{id}?full=1", DatasetKind.API), AccessMode.WRITE, job, http_method="PUT"),
        _access(Dataset("endpoint", "users/{id}#top", DatasetKind.API), AccessMode.WRITE, job, http_method="DELETE"),
        _access(Dataset("https://api.vendor.com", "/v2/eod/{day}", DatasetKind.API), AccessMode.READ, job),
        _access(Dataset("http://api.vendor.com", "/v2/fx", DatasetKind.API), AccessMode.READ, job),
    ]
    document = entitix_document(_graph(ExtractionResult(job.name, "typescript", [job], calls)), CONTEXT)
    entities = {e["name"]: e for e in document["entities"]}
    assert set(entities) == {"proj API", "api.vendor.com"}, "the relative URLs are the code base's own API"
    assert entities["proj API"]["description"].startswith("The API called by relative URLs, 3 endpoints")
    endpoints = {(c["table_name"], c["name"]): c["data_type"] for c in document["columns"]}
    assert endpoints == {
        ("proj API", "/auth/login"): "POST", ("proj API", "/auth/me"): "GET",
        ("proj API", "/users/{id}"): "GET, PUT, DELETE",
        ("api.vendor.com", "/v2/eod/{day}"): "HTTP", ("api.vendor.com", "/v2/fx"): "HTTP",
    }, "an endpoint called with other query strings is one column; http and https of a host are one API"  # fmt: skip
    imported = import_document(document)
    assert imported.errors == [] and not imported.skipped
    assert {(usage, column) for *_, usage, column in imported.uses} == {
        ("WRITE", "proj API./auth/login"), ("READ", "proj API./auth/me"),
        ("READ", "proj API./users/{id}"), ("WRITE", "proj API./users/{id}"),
        ("READ", "api.vendor.com./v2/eod/{day}"), ("READ", "api.vendor.com./v2/fx"),
    }  # fmt: skip


def test_datasets_of_two_systems_with_one_name_are_named_with_their_system() -> None:
    other = Dataset("postgres://db:5432/app", "mart.pnl", DatasetKind.TABLE)
    topics = [
        Dataset("kafka://a:9092", "fills", DatasetKind.STREAM),
        Dataset("kafka://b:9092", "fills", DatasetKind.STREAM),
    ]
    job = Job("proj", "sync.py", "python")
    graph = _graph(ExtractionResult(job.name, "python", [job], [_access(t, AccessMode.READ, job) for t in topics],
                                    [_flow(PNL, other, job)]))  # fmt: skip
    document = entitix_document(graph, CONTEXT)
    assert {e["name"] for e in document["entities"]} == {
        "mart.pnl · warehouse", "mart.pnl · postgres db:5432/app", "fills · kafka a:9092", "fills · kafka b:9092",
    }  # fmt: skip
    assert ("postgres://db:5432/app", "db", 5432) in {
        (s["name"], s["host"], s["port"]) for s in document["data_sources"]
    }
    assert import_document(document).flows == {("mart.pnl · warehouse.*", "mart.pnl · postgres db:5432/app.*")}


def test_only_jobs_that_use_data_are_processes() -> None:
    config = Job("proj", "config/settings.yaml", "yaml")
    reference = ExtractionResult(config.name, "yaml", [config], [_access(GRANTED, AccessMode.REFERENCE, config)])
    assert entitix_document(_graph(reference), CONTEXT)["entities"] == [], "a store it only names is no entity"
    model = Job("proj", "app/models.py", "python")
    declared = ExtractionResult(model.name, "python", [model], [_access(PNL, AccessMode.REFERENCE, model)])
    graph = _graph(reference, declared).with_schemas([DatasetSchema(PNL, (SchemaField("pnl", "NUMERIC"),), "m.py")])
    document = entitix_document(graph, CONTEXT)
    assert document["processes"] == [] and document["mappings"] == []
    assert [e["name"] for e in document["entities"]] == ["mart.pnl"], "a table its model declares is an entity"


def test_what_tests_do_and_what_no_evidence_is_sure_of_are_left_out() -> None:
    job = Job("proj", "etl/load.py", "python")
    test = Job("proj", "tests/test_load.py", "python")
    named = {
        Dataset("file", "fixtures/x.csv", DatasetKind.FILE): test,
        Dataset("file", "attachment.csv", DatasetKind.FILE): job,  # only a string that looks like a path
        Dataset("warehouse", "{table}", DatasetKind.TABLE): job,
        Dataset("file", "site/index.html", DatasetKind.FILE): job,
        Dataset("s3://cdn", "img/logo.png", DatasetKind.OBJECT_STORE): job,
        Dataset("file", "dist/robots.txt", DatasetKind.FILE): job,
    }
    accesses = [_access(TRADES, AccessMode.READ, job), _access(TRADES, AccessMode.WRITE, test)]
    accesses += [
        _access(dataset, AccessMode.READ, by, 0.35 if dataset.name == "attachment.csv" else 0.9)
        for dataset, by in named.items()
    ]
    flows = [_flow(TRADES, PNL, test)]
    graph = _graph(ExtractionResult(job.name, "python", [job, test], accesses, flows))
    document = entitix_document(graph, CONTEXT)
    assert [e["name"] for e in document["entities"]] == ["raw.trades"]
    assert [p["name"] for p in document["processes"]] == ["etl/load.py · proj"]
    assert {m["usage_type"] for m in document["mappings"]} == {"READ"}


def test_a_database_is_the_data_source_of_its_tables_not_an_entity() -> None:
    database = Dataset("postgres://db:5432", "oms", DatasetKind.DATABASE)
    job = Job("proj", "load.py", "python")
    accesses = [_access(database, AccessMode.READ, job), _access(TRADES, AccessMode.READ, job)]
    document = entitix_document(_graph(ExtractionResult(job.name, "python", [job], accesses)), CONTEXT)
    assert [e["name"] for e in document["entities"]] == ["raw.trades"]
    assert {(s["name"], s["source_type"], s["host"]) for s in document["data_sources"]} == {
        ("postgres://db:5432", "DATABASE", "db"), ("warehouse", "DATABASE", None),
    }  # fmt: skip
    assert import_document(document).errors == []


def test_long_names_are_cut_to_what_entitix_holds() -> None:
    long = Dataset("warehouse", "raw." + "x" * 300, DatasetKind.TABLE)
    job = Job("proj", "load.py", "python")
    flow = _flow(long, PNL, job, ColumnMapping("pnl", "y" * 300))
    document = entitix_document(_graph(ExtractionResult(job.name, "python", [job], [], [flow])), CONTEXT)
    imported = import_document(document)
    assert imported.errors == [] and not imported.skipped
    ((source, target),) = imported.flows
    assert target == "mart.pnl.pnl" and source.endswith("…") and len(document["entities"][1]["name"]) == 255


def test_the_import_file_is_deterministic_json() -> None:
    exporter = get_exporter("entitix")
    assert (exporter.extension, exporter.imports_into_entitix) == ("entitix.json", True)
    rendered = exporter.render(_scan(), CONTEXT)
    assert rendered == exporter.render(_scan(), ExportContext(project="proj", version="9.9.9"))
    assert json.loads(rendered) == entitix_document(_scan(), CONTEXT)
    assert list(json.loads(rendered)) == [
        "systems", "projects", "entities", "columns", "processes", "mappings", "data_sources",
    ]  # fmt: skip


def test_an_empty_scan_is_an_empty_data_model() -> None:
    document = entitix_document(LineageGraph(), ExportContext())
    assert [p["name"] for p in document["projects"]] == ["lineage-scanner"]
    assert all(not document[k] for k in ("entities", "columns", "processes", "mappings", "data_sources"))
    assert import_document(document).errors == []
