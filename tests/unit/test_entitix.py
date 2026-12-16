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
from lineage_scanner.exporters.entitix import WHOLE, entitix_document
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


def _access(dataset: Dataset, mode: AccessMode, job: Job) -> Access:
    return Access(dataset, mode, job, SourceLocation(job.source_path, 2), "test", 0.9)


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
    report, latest, topic = (f"{d.id}.{WHOLE}" for d in (REPORT, LATEST, TOPIC))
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
    assert _steps(document, "proj: sql/pnl.sql") == [
        "sql/pnl.sql",
        "sql/pnl.sql → mart.pnl.pnl",
        "sql/pnl.sql → mart.pnl.qty_abs",
    ]
    assert _steps(document, "proj: eod") == [
        "eod",
        "transform",
        "publish",  # after the task it waits for
        "publish → kafka://pnl.v1",
        "publish → s3://lake/reports/latest.parquet",
    ]
    (process,) = [p for p in document["processes"] if p["name"] == "proj: eod"]
    split = process["steps"][3]
    assert split["description"] == "What publish writes to kafka://pnl.v1"
    assert split["step_metadata"] == {"job": "eod.publish", "path": "dags/eod.py", "language": "python",
                                      "target": "kafka://pnl.v1"}  # fmt: skip
    by_step = {(m["step_name"], m["source_column"], m["target_column"]) for m in document["mappings"]}
    assert ("sql/pnl.sql", "name", "desk") in by_step  # a single target stays in the step


def test_a_filter_column_that_also_flows_is_mapped_once_into_its_target() -> None:
    mappings = entitix_document(_scan(), CONTEXT)["mappings"]
    reads = {(m["source_column"], m["target_table"], m["target_column"])
             for m in mappings if m["source_table"] == "raw.trades" and m["process_name"] == "proj: sql/pnl.sql"}  # fmt: skip
    assert reads == {
        ("trade_date", "mart.pnl", "trade_date"),
        ("status", "", ""),  # read by the filter only
        ("qty", "mart.pnl", "pnl"),
        ("qty", "mart.pnl", "qty_abs"),
    }


def test_reads_and_writes_no_flow_explains_are_uses_of_the_whole_dataset() -> None:
    imported = import_document(entitix_document(_scan(), CONTEXT))
    script = {(usage, column) for process, _, usage, column in imported.uses if process == "proj: jobs/export.py"}
    assert script == {
        ("READ", "mart.pnl.*"),
        ("WRITE", f"{PUBSUB.id}.*"),
        ("UPDATE", "raw.trades.*"),
    }, "references and dynamic datasets are left out"
    sql = {(usage, column) for process, _, usage, column in imported.uses if process == "proj: sql/pnl.sql"}
    assert ("READ", "raw.trades.*") not in sql, "a read a flow explains is not repeated"


def test_entities_columns_and_data_sources() -> None:
    document = entitix_document(_scan(), CONTEXT)
    entities = {e["name"]: e["entity_type"] for e in document["entities"]}
    assert entities == {
        "raw.trades": "TABLE", "ref.desks": "TABLE", "mart.pnl": "TABLE",
        REPORT.id: "FILE", LATEST.id: "FILE", GRANTED.id: "FILE",
        TOPIC.id: "KAFKA_TOPIC", PUBSUB.id: "MESSAGE_QUEUE",
    }  # fmt: skip
    columns = {(c["table_name"], c["name"]) for c in document["columns"]}
    assert {("mart.pnl", "pnl"), ("mart.pnl", "*"), ("raw.trades", "status")} <= columns
    assert all(c["data_type"] == "UNKNOWN" and c["entity_id"] for c in document["columns"])
    assert {(s["name"], s["source_type"], s["host"]) for s in document["data_sources"]} == {
        ("warehouse", "DATABASE", None), ("s3://lake", "FILE_SYSTEM", "lake"),
        ("kafka", "KAFKA_CLUSTER", None), ("pubsub", "MQ_BROKER", None),
    }  # fmt: skip
    (system,), (project,) = document["systems"], document["projects"]
    assert (system["name"], project["name"], project["system_id"]) == ("proj", "proj", system["id"])
    assert "lineage-scanner 9.9.9" in project["description"]


def test_columns_are_the_declared_fields_with_their_types_then_the_lineage_columns() -> None:
    api = Dataset("https://svc.io", "/v1/pnl", DatasetKind.API)
    graph = _scan()
    graph = replace(graph, datasets={**graph.datasets, api.id: api}).with_schemas([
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
    (endpoint,) = [c for c in document["columns"] if c["table_name"] == api.id]
    assert endpoint | {"id": 0} == {
        "id": 0, "entity_id": endpoint["entity_id"], "schema": "", "table_name": api.id, "name": "pnl",
        "data_type": "decimal", "is_primary_key": False, "is_nullable": True, "is_unique": False,
        "description": "P&L of the desk",
    }  # fmt: skip
    entity = next(e for e in document["entities"] if e["id"] == endpoint["entity_id"])
    assert entity["entity_type"] == "REST_API"
    imported = import_document(document)
    assert imported.errors == [] and not imported.skipped
    assert imported.created["columns"] == len(document["columns"])


def test_tables_of_the_same_name_in_two_systems_are_named_by_uri() -> None:
    other = Dataset("postgres://db:5432/app", "mart.pnl", DatasetKind.TABLE)
    job = Job("proj", "sync.py", "python")
    graph = _graph(ExtractionResult(job.name, "python", [job], [], [_flow(PNL, other, job)]))
    document = entitix_document(graph, CONTEXT)
    assert {e["name"] for e in document["entities"]} == {"warehouse://mart.pnl", "postgres://db:5432/app/mart.pnl"}
    assert ("postgres://db:5432/app", "db", 5432) in {
        (s["name"], s["host"], s["port"]) for s in document["data_sources"]
    }
    assert import_document(document).flows == {("warehouse://mart.pnl.*", "postgres://db:5432/app/mart.pnl.*")}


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
