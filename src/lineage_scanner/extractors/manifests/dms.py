"""AWS Database Migration Service: which tables a replication moves, and where they land.

An endpoint is a database (``EngineName`` with server and database) or a service: S3, Kinesis, Kafka,
DynamoDB, OpenSearch, DocumentDB / MongoDB, Redshift. A replication task (or serverless replication config) pairs
a source and a target endpoint with *table mappings*: ``selection`` rules include or exclude schemas and tables
(``%`` is a wildcard), ``transformation`` rules rename them on the target (``rename``, ``add-prefix``,
``convert-lowercase`` ... - the rule with the lowest ``rule-id`` wins for an object). Literal selections become
table-level flows, named on the target the way DMS writes them:

* relational targets: ``<schema>.<table>`` in the SQL namespace (Redshift: ``redshift``), so CDC joins the
  lineage of the queries that use the tables - a migration that keeps every name maps a table onto itself,
  which is no flow;
* S3: ``s3://<bucket>/<folder>/<schema>/<table>`` (full-load and CDC files of a table share that folder);
* Kinesis / Kafka: the one stream or topic every table is written to; DynamoDB / OpenSearch: one table / index
  per table; DocumentDB / MongoDB: ``<database>.<collection>``.

Wildcard selections cannot be listed statically; they move the source database into the target container
(medium confidence). Endpoint settings are read from CloudFormation (``S3Settings.BucketName``) and Terraform
(``s3_settings { bucket_name }``) alike: keys are compared case- and underscore-insensitively.
"""

from __future__ import annotations

import fnmatch
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final

from lineage_scanner.domain.cloud import cloud_dataset, engine_system, from_arn
from lineage_scanner.domain.models import Confidence, Dataset, DatasetKind
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.extractors.manifests.base import Findings, mappings, text

K = DatasetKind
DETECTOR: Final = "dms"
_SERVICES: Final = frozenset({"s3", "kinesis", "kafka", "dynamodb", "opensearch", "elasticsearch", "docdb",
                              "mongodb", "neptune", "redis"})  # fmt: skip
_REDSHIFT: Final = frozenset({"redshift", "redshift-serverless"})
_DEFAULT_TOPIC: Final = "kafka-default-topic"


def normalized(node: Any) -> Any:
    """Keys lower-cased without underscores; one-element lists of mappings (Terraform blocks) unwrapped."""
    if isinstance(node, Mapping):
        return {str(key).replace("_", "").lower(): normalized(value) for key, value in node.items()}
    if isinstance(node, list) and len(node) == 1 and isinstance(node[0], Mapping):
        return normalized(node[0])
    if isinstance(node, list):
        return [normalized(item) for item in node]
    return node


@dataclass(frozen=True, slots=True)
class Endpoint:
    name: str
    engine: str
    settings: Mapping[str, Any]

    @classmethod
    def of(cls, properties: Mapping[str, Any], name: str = "", engine: str = "") -> Endpoint:
        settings = normalized(properties)
        engine = engine or text(settings.get("enginename")).lower()
        return cls(text(settings.get("endpointidentifier") or settings.get("endpointid")) or name, engine, settings)

    def get(self, *path: str) -> str:
        node: Any = self.settings
        for step in path:
            node = node.get(step) if isinstance(node, Mapping) else None
        return text(node)

    @property
    def family(self) -> str:
        if self.engine in _REDSHIFT:
            return "redshift"
        if self.engine in {"aurora-postgresql", "postgres", "babelfish"}:
            return "relational"
        return self.engine if self.engine in _SERVICES else "relational"

    @property
    def database(self) -> str:
        return self.get("databasename") or self.get("mongodbsettings", "databasename") or self.get(
            "docdbsettings", "databasename")  # fmt: skip

    def container(self, resolver: DatasetResolver) -> Dataset | None:
        """The database, bucket folder, stream or topic of the endpoint."""
        match self.family:
            case "s3":
                bucket = self.get("s3settings", "bucketname") or self.get("bucketname")
                folder = self.get("s3settings", "bucketfolder") or self.get("bucketfolder")
                return cloud_dataset("s3", f"{bucket}/{folder}".rstrip("/"), K.OBJECT_STORE) if bucket else None
            case "kinesis":
                arn = self.get("kinesissettings", "streamarn")
                return from_arn(arn) if arn else None
            case "kafka":
                return Dataset("kafka", self.get("kafkasettings", "topic") or _DEFAULT_TOPIC, K.STREAM)
            case "dynamodb" | "opensearch" | "elasticsearch" | "neptune" | "redis":
                return Dataset(self.engine, self.name or self.engine, K.DATABASE)
        server, database = self.get("servername"), self.database
        if not server and not database:
            return None
        system = "redshift" if self.family == "redshift" else engine_system(self.engine) or "database"
        port = self.get("port")
        location = f"{server}:{port}" if server and port else server or "unknown"
        return resolver.from_uri(f"{system}://{location}/{database}") or Dataset(system, location, K.DATABASE)

    def table(self, schema: str, table: str, resolver: DatasetResolver) -> Dataset | None:
        """Where a table of this endpoint lives (source) or lands (target)."""
        match self.family:
            case "s3":
                container = self.container(resolver)
                if container is None:
                    return None
                prefix = container.name.strip("/") if container.name != "/" else ""
                key = "/".join(part for part in (prefix, schema, table) if part)
                return Dataset(container.namespace, key, K.OBJECT_STORE)
            case "kinesis" | "kafka":
                return self.container(resolver)
            case "dynamodb":
                return Dataset("dynamodb", table, K.TABLE)
            case "opensearch" | "elasticsearch":
                return Dataset("opensearch", table.lower(), K.TABLE)
            case "docdb" | "mongodb":
                return Dataset("mongodb", f"{schema or self.database}.{table}", K.TABLE)
            case "redshift":
                return resolver.table(f"{schema}.{table}" if schema else table, "redshift")
            case "neptune" | "redis":
                return self.container(resolver)
        return resolver.table(f"{schema}.{table}" if schema else table)


# ------------------------------------------------------------------ table mappings


@dataclass(frozen=True, slots=True)
class _Rule:
    id: int
    type: str
    action: str
    target: str
    schema: str
    table: str
    value: str
    old_value: str

    @classmethod
    def of(cls, rule: Mapping[str, Any]) -> _Rule:
        locator = rule.get("object-locator")
        locator = locator if isinstance(locator, Mapping) else {}
        try:
            number = int(text(rule.get("rule-id")) or 0)
        except ValueError:
            number = 0
        return cls(
            number, text(rule.get("rule-type")), text(rule.get("rule-action")), text(rule.get("rule-target")),
            text(locator.get("schema-name")), text(locator.get("table-name")), text(rule.get("value")),
            text(rule.get("old-value")),
        )  # fmt: skip

    def matches(self, schema: str, table: str, *, target: str) -> bool:
        if self.target and self.target != target:
            return False
        return _like(schema, self.schema or "%") and (target == "schema" or _like(table, self.table or "%"))


def _like(name: str, pattern: str) -> bool:
    return fnmatch.fnmatchcase(name, pattern.replace("%", "*"))


def _rules(mappings_node: object) -> list[_Rule]:
    if isinstance(mappings_node, str):
        try:
            mappings_node = json.loads(mappings_node)
        except ValueError:
            return []
    rules = mappings_node.get("rules") if isinstance(mappings_node, Mapping) else None
    return sorted((_Rule.of(rule) for rule in mappings(rules)), key=lambda rule: rule.id)


def _selected(rules: list[_Rule]) -> tuple[list[tuple[str, str]], bool]:
    """Literal ``(schema, table)`` selections, and whether a wildcard selects more."""
    tables: list[tuple[str, str]] = []
    wildcard = False
    for rule in rules:
        if rule.type != "selection" or rule.action not in {"include", "explicit"}:
            continue
        if "%" in rule.schema or "%" in rule.table or not rule.table:
            wildcard = True
        elif (rule.schema, rule.table) not in tables:
            tables.append((rule.schema, rule.table))
    excluded = [r for r in rules if r.type == "selection" and r.action == "exclude"]
    tables = [(s, t) for s, t in tables if not any(r.matches(s, t, target="table") for r in excluded)]
    return tables, wildcard


def _renamed(name: str, rule: _Rule) -> str:
    match rule.action:
        case "rename":
            return rule.value or name
        case "add-prefix":
            return rule.value + name
        case "add-suffix":
            return name + rule.value
        case "remove-prefix":
            return name.removeprefix(rule.value)
        case "remove-suffix":
            return name.removesuffix(rule.value)
        case "replace-prefix":
            return rule.value + name.removeprefix(rule.old_value) if name.startswith(rule.old_value) else name
        case "replace-suffix":
            return name.removesuffix(rule.old_value) + rule.value if name.endswith(rule.old_value) else name
        case "convert-lowercase":
            return name.lower()
        case "convert-uppercase":
            return name.upper()
    return name


def target_name(schema: str, table: str, rules: list[_Rule]) -> tuple[str, str]:
    """The target schema and table after transformation rules (the lowest matching ``rule-id`` per object)."""
    transformations = [r for r in rules if r.type == "transformation"]
    schema_rule = next((r for r in transformations if r.matches(schema, table, target="schema")), None)
    table_rule = next((r for r in transformations if r.matches(schema, table, target="table")), None)
    return (
        _renamed(schema, schema_rule) if schema_rule else schema,
        _renamed(table, table_rule) if table_rule else table,
    )


# ------------------------------------------------------------------ replication


def replicate(
    source: Endpoint, target: Endpoint, table_mappings: object, findings: Findings, line: int, *,
    attributes: Mapping[str, str | None] | None = None,
) -> None:  # fmt: skip
    """The flows of a replication from ``source`` to ``target``."""
    resolver = findings.context.resolver
    rules = _rules(table_mappings)
    tables, wildcard = _selected(rules)
    common = {"detector": DETECTOR, "attributes": attributes, "snippet": f"{source.name or source.engine} -> "
              f"{target.name or target.engine}"}  # fmt: skip
    for schema, table in tables:
        moved_from = source.table(schema, table, resolver)
        moved_to = target.table(*target_name(schema, table, rules), resolver)
        if moved_from is not None and moved_to is not None:
            findings.transfer(moved_from, moved_to, line, **common)  # type: ignore[arg-type]
    if wildcard or not tables:
        moved_from, moved_to = source.container(resolver), target.container(resolver)
        if moved_from is not None and moved_to is not None:
            findings.transfer(moved_from, moved_to, line, confidence=Confidence.MEDIUM, **common)  # type: ignore[arg-type]
