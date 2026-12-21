from __future__ import annotations

import pytest

from lineage_scanner.domain.graph import INFERRED_DETECTOR, LineageGraphBuilder
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    ColumnMapping,
    Confidence,
    Dataset,
    DatasetKind,
    DatasetSchema,
    ExtractionResult,
    Flow,
    Job,
    SchemaField,
    SourceLocation,
    merge_fields,
    unique_fields,
)
from lineage_scanner.domain.naming import DatasetResolver, normalize_path, templatize_url_path
from lineage_scanner.domain.redaction import evidence, redact

resolver = DatasetResolver()
_FAKE_AWS_KEY = "AKIA" + "ABCDEFGHIJKLMNOP"  # built at runtime so secret scanners do not flag the repository


@pytest.mark.parametrize(
    ("value", "expected", "kind"),
    [
        (
            "postgresql+psycopg2://u:secret@db.internal:5432/research",
            "postgres://db.internal:5432/research",
            "database",
        ),
        ("jdbc:postgresql://pg:5432/oms?user=a&password=b", "postgres://pg:5432/oms", "database"),
        ("jdbc:sqlserver://sql01:1433;databaseName=risk;password=x", "sqlserver://sql01:1433/risk", "database"),
        ("jdbc:oracle:thin:@ora01:1521:PROD", "oracle://ora01:1521/PROD", "database"),
        ("mongodb+srv://u:p@cluster0.abc.mongodb.net/md", "mongodb://cluster0.abc.mongodb.net/md", "database"),
        ("sqlite:///data/local.db", "sqlite://data/local.db", "database"),
        ("sqlite:////abs/x.db", "sqlite:///abs/x.db", "database"),
        ("s3a://quant-lake/trades/2024/", "s3://quant-lake/trades/2024", "object_store"),
        ("gs://bucket/path/file.parquet", "gs://bucket/path/file.parquet", "object_store"),
        ("abfss://raw@acct.dfs.core.windows.net/x", "abfss://raw@acct.dfs.core.windows.net/x", "object_store"),
        ("https://API.vendor.com/v1/users/42/orders?x=1", "https://api.vendor.com/v1/users/{id}/orders", "api"),
        ("http://localhost:{apis[0].port}/items/7?x=[1]", "http://localhost:{apis.0.port}/items/{id}", "api"),
        ("kafka://broker:9092/ticks", "kafka://broker:9092/ticks", "stream"),
        ("file:///tmp/a.csv", "file:///tmp/a.csv", "file"),
    ],
)
def test_resolver_parses_uris(value: str, expected: str, kind: str) -> None:
    dataset = resolver.resolve(value)
    assert dataset is not None
    assert dataset.id == expected
    assert dataset.kind.value == kind


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Server=tcp:sql01,1433;Database=risk;User Id=u;Password=p;", "sqlserver://sql01:1433/risk"),
        ("Driver={PostgreSQL};Server=pg;Port=5432;Database=md;Uid=u;Pwd=p", "postgres://pg:5432/md"),
        ("mysql:host=localhost;dbname=shop", "mysql://localhost/shop"),
        ("host=pg port=5432 dbname=pos user=u password=p", "postgres://pg:5432/pos"),
        ("user:pass@tcp(mysql:3306)/orders", "mysql://mysql:3306/orders"),
    ],
)
def test_resolver_parses_connection_strings(value: str, expected: str) -> None:
    dataset = resolver.resolve(value)
    assert dataset is not None
    assert dataset.id == expected
    assert "p" not in dataset.name.split("/")[-1] or dataset.name.endswith(("pos", "shop"))


def test_resolver_never_keeps_credentials() -> None:
    dataset = resolver.resolve("postgres://admin:hunter2@db/x")
    assert dataset is not None
    assert "hunter2" not in dataset.id and "admin" not in dataset.id


def test_table_names_are_normalised() -> None:
    assert resolver.table('RAW."Trades"').id == "warehouse://raw.Trades"  # type: ignore[union-attr]
    assert resolver.table("[dbo].[Orders]").id == "warehouse://dbo.Orders"  # type: ignore[union-attr]
    assert resolver.table("__tpl_schema__.prices").name == "{schema}.prices"  # type: ignore[union-attr]
    assert resolver.table("not a table") is None


def test_hints_and_paths() -> None:
    assert resolver.resolve("data\\raw\\x.csv", DatasetKind.FILE).id == "file://data/raw/x.csv"  # type: ignore[union-attr]
    assert resolver.resolve("/api/orders/123", DatasetKind.API).id == "endpoint://api/orders/{id}"  # type: ignore[union-attr]
    assert resolver.resolve("SPY", DatasetKind.MARKET_DATA, namespace="yfinance").id == "yfinance://SPY"  # type: ignore[union-attr]
    assert normalize_path("./a/../b.csv") == "b.csv"
    assert templatize_url_path("/v1/x/{id}/:name/550e8400-e29b-41d4-a716-446655440000") == "/v1/x/{id}/{name}/{uuid}"


@pytest.mark.parametrize(
    ("text", "secret"),
    [
        ("postgres://quant:SuperSecret@db/x", "SuperSecret"),
        ("jdbc:mysql://h/db?user=a&password=Pa55", "Pa55"),
        ("Server=x;Pwd=abc123;", "abc123"),
        ("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload", "eyJhbGciOiJIUzI1NiJ9"),
        (f"aws_key = '{_FAKE_AWS_KEY}'", _FAKE_AWS_KEY),
        ('api_key: "sk_live_123456"', "sk_live_123456"),
    ],
)
def test_redaction(text: str, secret: str) -> None:
    assert secret not in redact(text)
    assert secret not in evidence(text)


def test_evidence_is_single_line_and_bounded() -> None:
    snippet = evidence("a\n  b " + "x" * 500)
    assert "\n" not in snippet
    assert len(snippet) <= 240


def _access(dataset: Dataset, mode: AccessMode, job: Job) -> Access:
    return Access(dataset, mode, job, SourceLocation(job.name, 1), "test", Confidence.HIGH)


def test_graph_builder_merges_and_infers() -> None:
    job = Job("p", "etl.py")
    raw = Dataset("warehouse", "raw.trades", DatasetKind.TABLE)
    ref = Dataset("warehouse", "ref.desks", DatasetKind.TABLE)
    out = Dataset("file", "out.csv", DatasetKind.FILE)
    mart = Dataset("warehouse", "mart.pnl", DatasetKind.TABLE)
    explicit = Flow(raw, mart, job, SourceLocation("etl.py", 3), "sql", Confidence.HIGH, (ColumnMapping("pnl", "qty"),))
    duplicate = Flow(
        raw, mart, job, SourceLocation("etl.py", 3), "sql", Confidence.MEDIUM, (ColumnMapping("pnl", "price"),)
    )
    result = ExtractionResult(
        "etl.py", "python", [job],
        [_access(raw, AccessMode.READ, job), _access(ref, AccessMode.READ, job), _access(out, AccessMode.WRITE, job),
         _access(mart, AccessMode.WRITE, job)],
        [explicit, duplicate],
    )  # fmt: skip
    graph = LineageGraphBuilder().add(result).build()
    merged = graph.flows_between(raw.id, mart.id)
    assert len(merged) == 1
    assert {c.source_column for c in merged[0].columns} == {"qty", "price"}
    assert merged[0].confidence == Confidence.HIGH
    inferred = [f for f in graph.flows if f.detector == INFERRED_DETECTOR]
    assert {(f.source.id, f.target.id) for f in inferred} == {(raw.id, out.id), (ref.id, out.id)}
    assert set(graph.downstream(raw.id)) == {mart, out}
    assert set(graph.upstream(out.id)) == {raw, ref}
    assert graph.sources() == [raw, ref]
    assert graph.stats().datasets == 4


def test_graph_filtering_and_errors() -> None:
    job = Job("p", "a.py")
    a, b = Dataset("file", "a.csv"), Dataset("file", "b.csv")
    result = ExtractionResult("a.py", "python", [job], [], [Flow(a, b, job, SourceLocation("a.py"), "x", 0.2)])
    graph = LineageGraphBuilder(infer_cooccurrence=False).add(result).build()
    assert graph.filtered(0.5).flows == []
    with pytest.raises(KeyError):
        graph.upstream("missing://x")


def test_fields_complete_one_another_by_name() -> None:
    typed = (SchemaField("id", "BIGINT", False, True), SchemaField("px", "DECIMAL"))
    documented = (SchemaField("px", "NUMBER", True, description="Price"), SchemaField("qty"))
    assert merge_fields(typed, documented) == (
        SchemaField("id", "BIGINT", False, True),
        SchemaField("px", "DECIMAL", True, description="Price"),
        SchemaField("qty"),
    )
    assert [f.name for f in merge_fields(typed, documented, add=False)] == ["id", "px"]
    assert unique_fields([SchemaField("a", "INT"), SchemaField(""), SchemaField("a", description="A")]) == (
        SchemaField("a", "INT", description="A"),
    )


def test_graph_schemas_merge_follow_the_datasets_and_survive_filtering() -> None:
    job = Job("p", "a.py")
    a, b = Dataset("warehouse", "a", DatasetKind.TABLE), Dataset("api", "b", DatasetKind.API)
    flows = [
        Flow(a, b, job, SourceLocation("a.py"), "x", 0.9),
        Flow(b, Dataset("file", "c"), job, SourceLocation("a.py"), "x", 0.2),
    ]
    declared = DatasetSchema(Dataset("warehouse", "a"), (SchemaField("id", "INT"),), "ddl.sql", "schema.declared")
    result = ExtractionResult("a.py", "python", [job], [], flows, schemas=[
        DatasetSchema(b, (SchemaField("qty", "integer"),), "api.yaml", "openapi.schema"),
        DatasetSchema(b, (SchemaField("qty", description="Quantity"), SchemaField("px")), "api.yaml", "openapi.schema"),
    ])  # fmt: skip
    graph = LineageGraphBuilder(infer_cooccurrence=False).add(result).build()
    assert graph.schemas[b.id].fields == (SchemaField("qty", "integer", description="Quantity"), SchemaField("px"))
    graph = graph.with_schemas([declared, DatasetSchema(Dataset("warehouse", "elsewhere"), (SchemaField("x"),))])
    assert list(graph.schemas) == [b.id, a.id], "schemas of datasets the graph does not hold are left out"
    assert graph.schemas[a.id].dataset.kind is DatasetKind.TABLE, "the graph's dataset, with its kind"
    assert graph.filtered(0.5).schemas == graph.schemas
    assert set(graph.filtered(0.95).schemas) == set()


def test_dataset_identity_ignores_kind() -> None:
    assert Dataset("s3://b", "k", DatasetKind.OBJECT_STORE) == Dataset("s3://b", "k", DatasetKind.UNKNOWN)
    assert Dataset("warehouse", "t").id == "warehouse://t"
    assert Dataset("dynamic", "x").is_dynamic


def test_domain_objects_are_picklable() -> None:
    import pickle

    from lineage_scanner.domain.models import freeze_attributes

    job = Job("p", "a.py")
    access = Access(Dataset("file", "a.csv"), AccessMode.READ, job, SourceLocation("a.py", 1), "t",
                    attributes=freeze_attributes({"scope": "f", "none": None}))  # fmt: skip
    restored = pickle.loads(pickle.dumps(access))
    assert restored == access
    assert dict(restored.attributes) == {"scope": "f"}
    assert hash(restored.attributes) == hash(access.attributes)
