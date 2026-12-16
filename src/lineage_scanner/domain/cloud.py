"""Canonical datasets for managed cloud resources.

Infrastructure extractors (Terraform, CloudFormation, Kubernetes operators) and code rules name the same
bucket, queue or table in different ways - a resource attribute, an ARN, a queue URL. They all go through
this module so that one resource is one dataset.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Final

from lineage_scanner.domain.models import Dataset, DatasetKind

K = DatasetKind
OBJECT_STORE_SYSTEMS: Final = frozenset({"s3", "gs"})
SQL_ENGINES: Final = frozenset({"glue", "athena", "bigquery", "snowflake", "databricks", "redshift", "s3tables"})
ENGINES: Final[dict[str, str]] = {
    "aurora-postgresql": "postgres", "postgres": "postgres", "postgresql": "postgres", "aurora-mysql": "mysql",
    "aurora": "mysql", "mysql": "mysql", "mariadb": "mysql", "sqlserver-ee": "sqlserver", "sqlserver-se": "sqlserver",
    "sqlserver-ex": "sqlserver", "sqlserver-web": "sqlserver", "oracle-ee": "oracle", "oracle-se2": "oracle",
    "docdb": "mongodb", "neptune": "neptune",
}  # fmt: skip

_NAME_PART: Final = re.compile(r"(?:\{[^{}]*\}|[^.{}])+|\{")
_ARN: Final = re.compile(r"^arn:[\w\-]+:(?P<service>[\w\-]+):(?P<region>[^:]*):(?P<account>[^:]*):(?P<resource>.+)$")
_SQS_URL: Final = re.compile(
    r"^https?://(?:sqs\.[^/]+\.amazonaws\.com(?:\.cn)?|queue\.amazonaws\.com)/[^/]+/(?P<name>[\w\-{}.]+)/?$",
    re.IGNORECASE,
)


def cloud_dataset(system: str, name: str, kind: DatasetKind) -> Dataset:
    """``s3`` / ``gs`` buckets are object-store roots (``s3://bucket`` + key), everything else ``system://name``.

    Tables of query engines are named as their SQL names them (see :func:`engine_table`).
    """
    if kind is DatasetKind.OBJECT_STORE and system in OBJECT_STORE_SYSTEMS:
        bucket, _, key = name.partition("/")
        return Dataset(f"{system}://{bucket}", key.strip("/") or "/", kind)
    if kind is DatasetKind.TABLE and system in SQL_ENGINES:
        return Dataset(system, engine_table(system, name).lower(), kind)
    return Dataset(system, name, kind)


def name_parts(name: str) -> list[str]:
    """The parts of a dotted name; placeholders stay whole (``{var.dataset}.t`` -> ``{var.dataset}``, ``t``)."""
    return _NAME_PART.findall(name)


def engine_table(system: str, name: str) -> str:
    """A table name of a query engine in its canonical form.

    BigQuery tables are ``dataset.table``: the project (``project.dataset.table``, legacy ``project:dataset``)
    is dropped, because code and infrastructure rarely spell it the same way (a variable, the default project).
    """
    if system != "bigquery":
        return name
    parts = name_parts(name.replace(":", "."))
    return ".".join(parts[-2:]) if len(parts) > 2 else ".".join(parts)


def engine_system(engine: str) -> str:
    """Normalise a managed-database engine name (``aurora-postgresql`` -> ``postgres``)."""
    lowered = engine.strip().lower()
    return ENGINES.get(lowered, lowered.split("-", 1)[0] or "database")


def is_arn(value: str) -> bool:
    return _ARN.match(value.strip()) is not None


def from_arn(value: str) -> Dataset | None:
    """The data store an ARN names; ``None`` for compute, IAM and other non-data resources."""
    match = _ARN.match(value.strip())
    if match is None:
        return None
    handler = _ARN_RESOURCES.get(match.group("service").lower())
    if handler is None:
        return None
    if match.group("service").lower() == "s3" and match.group("region"):
        return None  # access points / S3 Outposts, not a bucket
    return handler(match.group("resource"))


def from_sqs_url(value: str) -> Dataset | None:
    match = _SQS_URL.match(value.strip())
    return Dataset("sqs", match.group("name"), K.QUEUE) if match else None


def _segments(resource: str, prefix: str) -> list[str] | None:
    if not resource.startswith(prefix):
        return None
    parts = [p for p in resource[len(prefix) :].split("/") if p]
    return parts or None


def _s3(resource: str) -> Dataset | None:
    bucket, _, key = resource.partition("/")
    key = key.rstrip("*").strip("/")
    if not bucket or bucket == "*":
        return None
    return cloud_dataset("s3", f"{bucket}/{key}" if key else bucket, K.OBJECT_STORE)


def _named(system: str, kind: DatasetKind, prefix: str = "") -> Callable[[str], Dataset | None]:
    def build(resource: str) -> Dataset | None:
        if not prefix:
            name = resource.split(":", 1)[0]
            return Dataset(system, name, kind) if name and name != "*" else None
        parts = _segments(resource, prefix)
        return Dataset(system, parts[0], kind) if parts and parts[0] != "*" else None

    return build


def _glue(resource: str) -> Dataset | None:
    table = _segments(resource, "table/")
    if table and len(table) >= 2:
        return Dataset("glue", f"{table[0]}.{table[1]}", K.TABLE)
    database = _segments(resource, "database/")
    return Dataset("glue", database[0], K.DATABASE) if database else None


def _timestream(resource: str) -> Dataset | None:
    parts = _segments(resource, "database/")
    if parts and len(parts) >= 3 and parts[1] == "table":
        return Dataset("timestream", f"{parts[0]}.{parts[2]}", K.TABLE)
    return Dataset("timestream", parts[0], K.DATABASE) if parts else None


def _kafka(resource: str) -> Dataset | None:
    topic = _segments(resource, "topic/")
    if topic and len(topic) >= 3:
        return Dataset("kafka", topic[2], K.STREAM)
    cluster = _segments(resource, "cluster/")
    return Dataset("kafka", cluster[0], K.STREAM) if cluster else None


def _colon_named(system: str, kinds: tuple[str, ...]) -> Callable[[str], Dataset | None]:
    def build(resource: str) -> Dataset | None:
        kind, _, name = resource.partition(":")
        return Dataset(system, name, K.DATABASE) if kind in kinds and name else None

    return build


_ARN_RESOURCES: Final[dict[str, Callable[[str], Dataset | None]]] = {
    "s3": _s3,
    "sqs": _named("sqs", K.QUEUE),
    "sns": _named("sns", K.STREAM),
    "dynamodb": _named("dynamodb", K.TABLE, "table/"),
    "kinesis": _named("kinesis", K.STREAM, "stream/"),
    "firehose": _named("firehose", K.STREAM, "deliverystream/"),
    "kafka": _kafka,
    "glue": _glue,
    "events": _named("eventbridge", K.STREAM, "event-bus/"),
    "es": _named("opensearch", K.DATABASE, "domain/"),
    "rds": _colon_named("rds", ("db", "cluster")),
    "redshift": _colon_named("redshift", ("cluster",)),
    "timestream": _timestream,
}
