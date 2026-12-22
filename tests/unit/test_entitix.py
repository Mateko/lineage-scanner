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
    assert _steps(document, "PNL · proj") == [
        "pnl.sql",
        "pnl.sql → mart.pnl.pnl",
        "pnl.sql → mart.pnl.qty_abs",
    ]
    assert _steps(document, "eod · proj") == [
        "transform",
        "publish",  # after the task it waits for
        "publish → pnl.v1",
        "publish → s3://lake/reports/latest.parquet",
    ]
    (process,) = [p for p in document["processes"] if p["name"] == "eod · proj"]
    split = process["steps"][2]
    assert split["description"] == "", "a description would widen the step over the next one"
    assert split["step_metadata"] == {"job": "eod.publish", "path": "dags/eod.py", "language": "python",
                                      "target": "pnl.v1"}  # fmt: skip
    by_step = {(m["step_name"], m["source_column"], m["target_column"]) for m in document["mappings"]}
    assert ("pnl.sql", "name", "desk") in by_step  # a single target stays in the step


def test_a_filter_column_that_also_flows_is_mapped_once_into_its_target() -> None:
    mappings = entitix_document(_scan(), CONTEXT)["mappings"]
    reads = {(m["source_column"], m["target_table"], m["target_column"])
             for m in mappings if m["source_table"] == "raw.trades" and m["process_name"] == "PNL · proj"}  # fmt: skip
    assert reads == {
        ("trade_date", "mart.pnl", "trade_date"),
        ("status", "", ""),  # read by the filter only
        ("qty", "mart.pnl", "pnl"),
        ("qty", "mart.pnl", "qty_abs"),
    }


def test_reads_and_writes_no_flow_explains_are_uses_of_the_whole_dataset() -> None:
    imported = import_document(entitix_document(_scan(), CONTEXT))
    script = {(usage, column) for process, _, usage, column in imported.uses if process == "Export · proj"}
    assert script == {
        ("READ", "mart.pnl.*"),
        ("WRITE", "projects/p/topics/pnl.*"),
        ("UPDATE", "raw.trades.*"),
    }, "references and dynamic datasets are left out"
    sql = {(usage, column) for process, _, usage, column in imported.uses if process == "PNL · proj"}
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
    ], "declared fields in their order, then other lineage columns; a use of the whole table is one of its columns"
    date, desk, note, pnl = (columns["mart.pnl", n] for n in ("trade_date", "desk", "note", "pnl"))
    assert (date["data_type"], date["is_nullable"], date["is_primary_key"]) == ("DATE", False, True)
    assert (desk["data_type"], desk["is_nullable"], desk["is_primary_key"]) == ("VARCHAR(64)", False, False)
    assert desk["description"] == "Declared in sql/ddl.sql, found by lineage-scanner 9.9.9"
    assert (len(note["data_type"]), note["description"]) == (100, "Free text"), "Entitix holds 100 characters"
    assert (pnl["data_type"], pnl["is_nullable"]) == ("UNKNOWN", True), "a column only lineage names"
    (endpoint,) = [c for c in document["columns"] if c["table_name"] == "pnl API · svc.io"]
    assert endpoint | {"id": 0} == {
        "id": 0, "entity_id": endpoint["entity_id"], "schema": "", "table_name": "pnl API · svc.io", "name": "pnl",
        "data_type": "decimal", "is_primary_key": False, "is_nullable": True, "is_unique": False,
        "description": "P&L of the desk",
    }, "an endpoint a schema declares, and nobody calls: its fields are the attributes of the API"  # fmt: skip
    entity = next(e for e in document["entities"] if e["id"] == endpoint["entity_id"])
    assert entity["entity_type"] == "REST_API" and "/v1/pnl" in entity["description"]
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


def test_every_resource_of_an_api_is_an_entity_whose_columns_are_arguments_and_never_paths() -> None:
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
    assert set(entities) == {"auth API", "users API", "eod API · api.vendor.com", "fx API · api.vendor.com"}, (
        "the relative URLs are the code base's own APIs, the others are named with their host"
    )
    assert entities["auth API"]["description"].startswith(
        "The API of the code base, endpoints /auth/login, /auth/me, found by"
    )
    assert entities["fx API · api.vendor.com"]["description"].startswith("The API at api.vendor.com, endpoint /v2/fx,")
    assert {(c["table_name"], c["name"]) for c in document["columns"]} == {
        ("auth API", WHOLE), ("users API", "id"), ("users API", "full"),
        ("eod API · api.vendor.com", "day"), ("fx API · api.vendor.com", WHOLE),
    }, "the parameters of the paths and the query strings; the whole where nothing is known"  # fmt: skip
    imported = import_document(document)
    assert imported.errors == [] and not imported.skipped
    assert {(usage, column) for *_, usage, column in imported.uses} == {
        ("WRITE", "auth API.*"), ("READ", "auth API.*"),
        ("READ", "users API.id"), ("UPDATE", "users API.id"), ("UPDATE", "users API.full"),
        ("DELETE", "users API.id"), ("READ", "eod API · api.vendor.com.day"), ("READ", "fx API · api.vendor.com.*"),
    }, "a call does what its HTTP method does"  # fmt: skip


def test_a_resource_in_the_scope_of_another_is_an_api_of_its_own_where_paths_go_on_below_it() -> None:
    job = Job("proj", "ui/api.ts", "typescript")
    paths = [
        "shops/{shopId}/orders",
        "shops/{shopId}/orders/{id}",
        "shops/{shopId}/close",
        "shops",
        "${BASE}/api/shops/{id}",
    ]
    calls = [_access(Dataset("endpoint", path, DatasetKind.API), AccessMode.READ, job) for path in paths]
    calls.append(_access(Dataset("endpoint", "{url}", DatasetKind.API), AccessMode.READ, job))
    calls.append(_access(Dataset("https://example.com", "/x", DatasetKind.API), AccessMode.READ, job))
    calls.append(_access(Dataset("http://localhost:8000", "/api/shops", DatasetKind.API), AccessMode.READ, job))
    document = entitix_document(_graph(ExtractionResult(job.name, "typescript", [job], calls)), CONTEXT)
    endpoints = {e["name"]: e["description"].partition(", found by")[0] for e in document["entities"]}
    assert endpoints == {
        "orders API": "The API of the code base, endpoints /shops/{shopId}/orders, /shops/{shopId}/orders/{id}",
        "shops API": "The API of the code base, endpoints /shops, /shops/{id}, /shops/{shopId}/close",
    }, "an action stays with its resource; a URL of placeholders and a host for examples are no API"


def test_what_is_done_to_an_item_stays_with_its_resource_whichever_module_serves_it() -> None:
    api, pages = Job("proj", "app/api.py", "python"), Job("proj", "app/pages.py", "python")
    slack, members = Job("proj", "app/slack.py", "python"), Job("proj", "app/members.py", "python")
    served = [
        (api, "checks", "checks"), (pages, "checks/{code}/remove", "remove"), (pages, "checks/{code}/name", "name"),
        (api, "projects", "projects"), (slack, "projects/{code}/add_slack", "add_slack"),
        (members, "projects/{code}/members", "members"), (pages, "integrations/{code}/verify/{token}", "verify"),
        (pages, "integrations", "integrations"),
    ]  # fmt: skip
    accesses = [
        _access(Dataset("endpoint", path, DatasetKind.API), AccessMode.REFERENCE, job, http_method="GET",
                role="server", scope=scope)
        for job, path, scope in served
    ]  # fmt: skip
    results = [ExtractionResult(job.name, "python", [job], [a for a in accesses if a.job == job]) for job in
               (api, pages, slack, members)]  # fmt: skip
    document = entitix_document(_graph(*results), CONTEXT)
    endpoints = {e["name"]: e["description"].partition(", found by")[0] for e in document["entities"]}
    assert endpoints == {
        "checks API": "The API of the code base, endpoints /checks, /checks/{code}/name, /checks/{code}/remove",
        "integrations API": "The API of the code base, endpoints /integrations, /integrations/{code}/verify/{token}",
        "members API": "The API of the code base, endpoint /projects/{code}/members",
        "projects API": "The API of the code base, endpoints /projects, /projects/{code}/add_slack",
    }, "an action or a part of an item is no resource; rows another module serves are"


_HANDLERS = ("list_users", "update_user", "delete_user", "ping")  # in the order of the module


def _served(path: str, scope: str, method: str, job: Job) -> Access:
    access = _access(Dataset("endpoint", path, DatasetKind.API), AccessMode.REFERENCE, job, http_method=method,
                     role="server", scope=scope)  # fmt: skip
    return replace(access, location=SourceLocation(job.source_path, _HANDLERS.index(scope) * 10))


def test_where_the_code_base_serves_an_api_its_processes_are_what_the_requests_do() -> None:
    client, server = Job("proj", "ui/api.ts", "typescript"), Job("proj", "app/api/users.py", "python")
    service, worker = Job("proj", "app/mail.py", "python"), Job("proj", "app/worker.py", "python", entry_point=True)
    resolver = Job("proj", "app/graphql.py", "python")  # no handler calls it: it handles requests of its own
    store = Job("proj", "app/store.py", "python")  # lends a function to the worker
    migration = Job("proj", "db.a1", "python", "db/versions/a1.py", parent="db")
    migrations = Job("proj", "db", "python", "db/versions/a1.py", title="Database migrations")
    users, logs = (Dataset("warehouse", name, DatasetKind.TABLE) for name in ("users", "logs"))
    item, every = (Dataset("endpoint", path, DatasetKind.API) for path in ("api/users/{user_id}", "api/users"))
    accesses = [
        _access(Dataset("endpoint", "users/{userId}", DatasetKind.API), AccessMode.READ, client, http_method="GET"),
        _served(item.name, "update_user", "PUT", server),
        _served(every.name, "list_users", "GET", server),
        _served(item.name, "delete_user", "DELETE", server),
        _served(f"{item.name}/ping", "ping", "POST", server),
        _access(users, AccessMode.READ, server, scope="update_user", statement="SELECT", columns="id"),
        _access(users, AccessMode.WRITE, server, scope="delete_user", statement="DELETE", condition_columns="id"),
        _access(logs, AccessMode.WRITE, server, scope="delete_user", statement="INSERT"),
        _access(users, AccessMode.READ, service),
        _access(users, AccessMode.READ, worker, columns="email"),
        _access(users, AccessMode.WRITE, resolver, statement="UPDATE", columns="email"),
        _access(users, AccessMode.READ, store, columns="email", scope="emails"),
        _access(users, AccessMode.WRITE, store, statement="UPDATE", columns="email", scope="purge"),
        _access(users, AccessMode.WRITE, migration, statement="UPDATE"),
    ]
    name = ColumnMapping("name", "name")
    flows = [
        replace(_flow(item, users, server), scope="update_user", columns=(name,)),
        replace(_flow(users, item, server), scope="update_user", columns=(name,)),  # the row it answers with
        replace(_flow(item, logs, server), scope="update_user"),  # a log of the change
        replace(_flow(users, every, server), scope="list_users", columns=(name, ColumnMapping("total", "id"))),
    ]
    jobs = [client, server, service, worker, resolver, store, migrations, migration]
    fields = (SchemaField("id", "integer", False), SchemaField("name", "string", False), SchemaField("total"))
    graph = _graph(ExtractionResult("x", "python", jobs, accesses, flows)).with_schemas([
        DatasetSchema(users, (SchemaField("id", "INTEGER", False, True), SchemaField("name"), SchemaField("email"))),
        DatasetSchema(every, fields),
    ])  # fmt: skip
    graph = replace(
        graph,
        uses={server.id: ("app.mail.Mailer",), resolver.id: ("app.mail.send",)},  # what the handlers create or call
        calls={worker.id: ("app.store.emails",)},  # a function of app/store.py: what it does, the worker does
    )
    document = entitix_document(graph, CONTEXT)
    assert {p["name"]: [s["name"] for s in p["steps"]] for p in document["processes"]} == {
        "Manage users · proj": ["List users", "Update user", "Delete user"],
        "Graphql · proj": ["graphql.py"],
        "Store · proj": ["Purge"],
        "Worker · proj": ["worker.py"],
    }, "no client, no module or function that is lent, no migration, no request that touches no data"
    imported = import_document(document)
    assert imported.errors == [] and not imported.skipped
    by_step = {
        (m["step_name"], m["usage_type"], m["source_table"], m["source_column"], m["target_table"], m["target_column"])
        for m in document["mappings"]
        if m["process_name"].startswith("Manage")
    }
    assert by_step == {
        ("List users", "READ", "users", "name", "users API", "name"),
        ("List users", "READ", "users", "id", "users API", "total"),
        ("Update user", "UPDATE", "users API", "name", "users", "name"),
        ("Delete user", "DELETE", "users", "id", "", ""),
    }, "what each request does, without the checks, the log and the row a change answers with"
    api = {c["name"]: (c["data_type"], c["is_primary_key"]) for c in document["columns"]
           if c["table_name"] == "users API"}  # fmt: skip
    assert api == {"id": ("integer", True), "name": ("string", False), "total": ("UNKNOWN", False)}
    (process,) = [p for p in document["processes"] if p["name"].startswith("Manage")]
    assert process["description"].startswith("What requests to the users API do with data, in app/api/users.py")
    metadata = {s["name"]: s["step_metadata"]["request"] for s in process["steps"]}
    assert metadata["Update user"] == "PUT /api/users/{user_id}", "where it is served stays in the metadata"


def test_each_object_of_a_module_with_several_is_a_process_and_its_functions_the_steps() -> None:
    job = Job("proj", "src/api/client.ts", "typescript")
    calls = [
        _access(Dataset("endpoint", path, DatasetKind.API), AccessMode.READ, job, http_method="GET", scope=scope)
        for path, scope in (("users", "usersApi.list"), ("users/{id}", "usersApi.get"), ("files", "fileStore.list"),
                            ("health", "ping"))
    ]  # fmt: skip
    document = entitix_document(_graph(ExtractionResult(job.name, "typescript", [job], calls)), CONTEXT)
    assert {p["name"]: [s["name"] for s in p["steps"]] for p in document["processes"]} == {
        "Users API client · proj": ["Get", "List"],
        "File store · proj": ["List"],
        "API client · proj": ["Ping"],
    }
    (step,) = next(p for p in document["processes"] if p["name"].startswith("File store"))["steps"]
    assert step["step_metadata"]["function"] == "fileStore.list"
    assert import_document(document).errors == []


def test_processes_are_named_for_what_they_are_with_more_of_the_path_where_two_share_a_name() -> None:
    paths = ["etl/load_prices.py", "billing/export.py", "orders/export.py", "app/main.py", "run.py", "api/users.py",
             "api/admin/users.py"]  # fmt: skip
    jobs = [Job("proj", path, "python") for path in paths]
    accesses = [_access(TRADES, AccessMode.READ, job) for job in jobs]
    document = entitix_document(_graph(ExtractionResult("x", "python", jobs, accesses)), CONTEXT)
    assert {p["name"] for p in document["processes"]} == {
        "Load prices · proj", "Billing export · proj", "Orders export · proj", "Main · proj", "Run · proj",
        "Users · proj", "Admin users · proj",
    }  # fmt: skip


def test_statements_do_what_they_do_to_the_columns_they_name() -> None:
    job = Job("proj", "jobs/fix.py", "python")
    accesses = [
        _access(PNL, AccessMode.WRITE, job, statement="UPDATE", columns="pnl", condition_columns="desk,trade_date"),
        _access(TRADES, AccessMode.WRITE, job, statement="DELETE", condition_columns="status"),
        _access(DESKS, AccessMode.READ, job, statement="SELECT", columns="name"),
    ]
    graph = _graph(ExtractionResult(job.name, "python", [job], accesses)).with_schemas(
        [DatasetSchema(TRADES, (SchemaField("id", "INT", False, True), SchemaField("status", "TEXT")), "ddl.sql")]
    )
    imported = import_document(entitix_document(graph, CONTEXT))
    assert imported.errors == []
    assert {(usage, column) for *_, usage, column in imported.uses} == {
        ("UPDATE", "mart.pnl.pnl"), ("READ", "mart.pnl.desk"), ("READ", "mart.pnl.trade_date"),
        ("DELETE", "raw.trades.id"), ("READ", "raw.trades.status"), ("READ", "ref.desks.name"),
    }, "a delete is of rows: of their key"  # fmt: skip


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
    assert [p["name"] for p in document["processes"]] == ["Load · proj"]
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
    assert (exporter.extension, exporter.imports_into_entitix) == ("entitix.json", False), "deprecated"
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
