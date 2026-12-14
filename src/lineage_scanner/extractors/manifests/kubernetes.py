"""Kubernetes custom resources that declare data stores and pipelines.

Operators turn manifests into infrastructure: Strimzi (``KafkaTopic``, ``KafkaConnector``), Google Config
Connector (``*.cnrm.cloud.google.com``), AWS Controllers for Kubernetes (``*.services.k8s.aws``), Crossplane
providers (``*.upbound.io``, ``*.crossplane.io``) and PostgreSQL operators. Datasets are named as the
Terraform extractor names the same cloud resources, so a bucket declared in either place is one dataset.
Physical names follow each operator's convention: ``spec.resourceID`` (Config Connector), the
``crossplane.io/external-name`` annotation (Crossplane), service-specific ``spec`` fields (ACK), and
``metadata.name`` otherwise.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Final

from lineage_scanner.analysis.iac.tables import kubernetes_table
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.cloud import cloud_dataset, engine_system
from lineage_scanner.domain.models import AccessMode, Confidence, Dataset, DatasetKind
from lineage_scanner.extractors.manifests.base import Findings, Interpreter, Part, lookup, mappings, split_list, text
from lineage_scanner.extractors.manifests.kafka_connect import Connector, analyze

K = DatasetKind
_EXTERNAL_NAME: Final = "crossplane.io/external-name"
_PLACEHOLDER: Final = re.compile(r"\{([^{}]+)\}")


@dataclass(frozen=True, slots=True)
class _Resource:
    group: str
    kind: str
    document: Mapping[str, Any]

    @classmethod
    def of(cls, document: Mapping[str, Any]) -> _Resource | None:
        api, kind = document.get("apiVersion"), document.get("kind")
        if not isinstance(api, str) or not isinstance(kind, str) or not isinstance(document.get("metadata"), Mapping):
            return None
        return cls(api.split("/", 1)[0] if "/" in api else "", kind, document)

    @property
    def family(self) -> tuple[str, str]:
        """(provider family, service) - ``("ack", "s3")``, ``("aws", "s3")``, ``("cnrm", "bigquery")`` ..."""
        group = self.group
        for suffix, family in ((".services.k8s.aws", "ack"), (".cnrm.cloud.google.com", "cnrm")):
            if group.endswith(suffix):
                return family, group.removesuffix(suffix)
        match = re.match(r"^(?P<service>[\w\-]+)\.(?P<cloud>aws|gcp|azure)\.(?:m\.)?(?:upbound|crossplane)\.io$", group)
        return (match.group("cloud"), match.group("service")) if match else (group, "")

    @property
    def name(self) -> str:
        """Physical name of the managed resource."""
        family, _ = self.family
        metadata = self.document["metadata"]
        if family == "cnrm" and text(lookup(self.document, "spec.resourceID")):
            return text(lookup(self.document, "spec.resourceID"))
        annotations = metadata.get("annotations")
        external = (
            text(annotations.get(_EXTERNAL_NAME))
            if family in {"aws", "gcp", "azure"} and isinstance(annotations, Mapping)
            else ""
        )
        return external or text(metadata.get("name"))

    def get(self, path: str) -> str:
        if path.startswith("="):  # literal default
            return path[1:]
        if path == "@name":
            return self.name
        if path.startswith("@"):  # Config Connector reference: `spec.<x>Ref` -> {name | external}
            return _reference(lookup(self.document, f"spec.{path[1:]}Ref"))
        return text(lookup(self.document, path))

    def render(self, template: str) -> str:
        """Fill ``{path|alternative|=default}`` placeholders; ``""`` when one stays empty."""
        missing = False

        def substitute(match: re.Match[str]) -> str:
            nonlocal missing
            value = next((v for v in (self.get(p) for p in match.group(1).split("|")) if v), "")
            missing = missing or not value
            return value

        rendered = _PLACEHOLDER.sub(substitute, template)
        return "" if missing else rendered

    def attributes(self, **extra: str | None) -> dict[str, str | None]:
        metadata = self.document["metadata"]
        return {
            "kind": f"{self.group}/{self.kind}" if self.group else self.kind,
            "resource": text(metadata.get("name")) or None,
            "namespace": text(metadata.get("namespace")) or None,
            **extra,
        }


def _reference(ref: object) -> str:
    if not isinstance(ref, Mapping):
        return ""
    external = text(ref.get("external"))
    return external.rstrip("/").rsplit("/", 1)[-1] if external else text(ref.get("name"))


@dataclass(frozen=True, slots=True)
class _Store:
    kind: DatasetKind
    system: str  # a `{path}` template for engines
    name: str  # template: `{path|alternative}`; `@name` = physical name, `@x` = Config Connector `xRef`


_STORES: Final[dict[tuple[str, str, str], _Store]] = {
    # AWS Controllers for Kubernetes
    ("ack", "s3", "Bucket"): _Store(K.OBJECT_STORE, "s3", "{spec.name|@name}"),
    ("ack", "dynamodb", "Table"): _Store(K.TABLE, "dynamodb", "{spec.tableName|@name}"),
    ("ack", "dynamodb", "GlobalTable"): _Store(K.TABLE, "dynamodb", "{spec.globalTableName|@name}"),
    ("ack", "sqs", "Queue"): _Store(K.QUEUE, "sqs", "{spec.queueName|@name}"),
    ("ack", "sns", "Topic"): _Store(K.STREAM, "sns", "{spec.name|@name}"),
    ("ack", "kinesis", "Stream"): _Store(K.STREAM, "kinesis", "{spec.name|@name}"),
    ("ack", "kafka", "Cluster"): _Store(K.STREAM, "kafka", "{spec.name|@name}"),
    ("ack", "rds", "DBInstance"): _Store(K.DATABASE, "{spec.engine}", "{spec.dbInstanceIdentifier|@name}"),
    ("ack", "rds", "DBCluster"): _Store(K.DATABASE, "{spec.engine}", "{spec.dbClusterIdentifier|@name}"),
    ("ack", "opensearchservice", "Domain"): _Store(K.DATABASE, "opensearch", "{spec.name|@name}"),
    ("ack", "elasticache", "ReplicationGroup"): _Store(K.DATABASE, "redis", "{spec.replicationGroupID|@name}"),
    # Crossplane (Upbound / crossplane-contrib providers)
    ("aws", "s3", "Bucket"): _Store(K.OBJECT_STORE, "s3", "{@name}"),
    ("aws", "dynamodb", "Table"): _Store(K.TABLE, "dynamodb", "{@name}"),
    ("aws", "sqs", "Queue"): _Store(K.QUEUE, "sqs", "{spec.forProvider.name|@name}"),
    ("aws", "sns", "Topic"): _Store(K.STREAM, "sns", "{spec.forProvider.name|@name}"),
    ("aws", "kinesis", "Stream"): _Store(K.STREAM, "kinesis", "{@name}"),
    ("aws", "firehose", "DeliveryStream"): _Store(K.STREAM, "firehose", "{spec.forProvider.name|@name}"),
    ("aws", "kafka", "Cluster"): _Store(K.STREAM, "kafka", "{spec.forProvider.clusterName|@name}"),
    ("aws", "glue", "CatalogDatabase"): _Store(K.DATABASE, "glue", "{@name}"),
    ("aws", "glue", "CatalogTable"): _Store(K.TABLE, "glue", "{spec.forProvider.databaseName}.{@name}"),
    ("aws", "rds", "Instance"): _Store(K.DATABASE, "{spec.forProvider.engine}", "{spec.forProvider.identifier|@name}"),
    ("aws", "rds", "Cluster"): _Store(K.DATABASE, "{spec.forProvider.engine}", "{@name}"),
    ("aws", "redshift", "Cluster"): _Store(K.DATABASE, "redshift", "{@name}"),
    ("gcp", "storage", "Bucket"): _Store(K.OBJECT_STORE, "gs", "{@name}"),
    ("gcp", "bigquery", "Dataset"): _Store(K.DATABASE, "bigquery", "{@name}"),
    ("gcp", "bigquery", "Table"): _Store(K.TABLE, "bigquery", "{spec.forProvider.datasetId}.{@name}"),
    ("gcp", "pubsub", "Topic"): _Store(K.STREAM, "pubsub", "{@name}"),
    ("gcp", "sql", "DatabaseInstance"): _Store(K.DATABASE, "cloudsql", "{@name}"),
    ("gcp", "sql", "Database"): _Store(K.DATABASE, "cloudsql", "{spec.forProvider.instance}/{@name}"),
    ("gcp", "spanner", "Database"): _Store(K.DATABASE, "spanner", "{spec.forProvider.instance}/{@name}"),
    ("azure", "storage", "Account"): _Store(K.OBJECT_STORE, "azure-storage", "{@name}"),
    ("azure", "storage", "Container"): _Store(
        K.OBJECT_STORE, "azure-blob", "{spec.forProvider.storageAccountName}/{@name}"
    ),
    ("azure", "eventhub", "EventHub"): _Store(K.STREAM, "eventhub", "{@name}"),
    ("azure", "servicebus", "Queue"): _Store(K.QUEUE, "servicebus", "{@name}"),
    # Google Config Connector
    ("cnrm", "storage", "StorageBucket"): _Store(K.OBJECT_STORE, "gs", "{@name}"),
    ("cnrm", "bigquery", "BigQueryDataset"): _Store(K.DATABASE, "bigquery", "{@name}"),
    ("cnrm", "bigquery", "BigQueryTable"): _Store(K.TABLE, "bigquery", "{@dataset}.{@name}"),
    ("cnrm", "pubsub", "PubSubTopic"): _Store(K.STREAM, "pubsub", "{@name}"),
    ("cnrm", "sql", "SQLInstance"): _Store(K.DATABASE, "cloudsql", "{@name}"),
    ("cnrm", "sql", "SQLDatabase"): _Store(K.DATABASE, "cloudsql", "{@instance}/{@name}"),
    ("cnrm", "spanner", "SpannerDatabase"): _Store(K.DATABASE, "spanner", "{@instance}/{@name}"),
    ("cnrm", "bigtable", "BigtableInstance"): _Store(K.DATABASE, "bigtable", "{@name}"),
    # PostgreSQL operators (the read-write service of a CloudNativePG cluster is `<cluster>-rw`)
    ("postgresql.cnpg.io", "", "Cluster"): _Store(
        K.DATABASE, "postgres", "{@name}-rw/{spec.bootstrap.initdb.database|=app}"
    ),
    ("postgresql.cnpg.io", "", "Database"): _Store(K.DATABASE, "postgres", "{spec.cluster.name}-rw/{spec.name|@name}"),
}  # fmt: skip


class KubernetesInterpreter(Interpreter):
    name = "kubernetes"

    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool:
        resource = _Resource.of(document)
        return resource is not None and _handler(resource) is not None

    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        resource = _Resource.of(document)
        handler = _handler(resource) if resource is not None else None
        if resource is not None and handler is not None:
            with findings.unit(f"{resource.kind}/{text(document['metadata'].get('name'))}"):
                handler(resource, findings)
        return ()


def _handler(resource: _Resource) -> Callable[[_Resource, Findings], None] | None:
    family, service = resource.family
    special = _HANDLERS.get((family, service, resource.kind))
    if special is not None:
        return special
    return _store if (family, service, resource.kind) in _STORES else None


# ----------------------------------------------------------------- handlers
def _store(resource: _Resource, findings: Findings) -> None:
    family, service = resource.family
    spec = _STORES[(family, service, resource.kind)]
    dataset = _dataset(resource, spec)
    if dataset is not None:
        findings.access(
            dataset, AccessMode.REFERENCE, _line(resource, findings), detector="kubernetes.resource",
            snippet=f"{resource.kind} {resource.name}", attributes=resource.attributes(),
        )  # fmt: skip


def _dataset(resource: _Resource, spec: _Store) -> Dataset | None:
    name = resource.render(spec.name)
    if not name:
        return None
    system = engine_system(resource.render(spec.system)) if "{" in spec.system else spec.system
    return cloud_dataset(system or "database", name, spec.kind)


def _line(resource: _Resource, findings: Findings) -> int:
    return findings.line(f"name: {text(resource.document['metadata'].get('name'))}", resource.kind)


def _table(resource: _Resource, findings: Findings) -> None:
    """A table store, plus its view SQL and external data locations (BigQuery, Glue)."""
    _store(resource, findings)
    table = kubernetes_table(resource.document)
    if table is None:
        return
    target = cloud_dataset(table.system, table.name, K.TABLE)
    line = _line(resource, findings)
    for location in table.locations:
        source = findings.context.resolver.from_uri(location)
        if source is not None:
            findings.transfer(source, target, line, detector="kubernetes.table", snippet=location,
                              attributes=resource.attributes())  # fmt: skip
    if table.query:
        first = next((row for row in table.query.splitlines() if row.strip()), "")
        start = findings.line(first.strip()) if first.strip() in findings.content else line
        findings.derive(table.name, table.query, start, detector="kubernetes.view", system=table.system,
                        dialect=table.dialect, relative=start != line)  # fmt: skip


def _kafka_topic(resource: _Resource, findings: Findings) -> None:
    topic = text(lookup(resource.document, "spec.topicName")) or resource.name
    cluster = text(lookup(resource.document, "metadata.labels", {}).get("strimzi.io/cluster"))
    findings.access(
        Dataset("kafka", topic, K.STREAM), AccessMode.REFERENCE, _line(resource, findings),
        detector="kubernetes.kafka_topic", snippet=f"KafkaTopic {topic}",
        attributes=resource.attributes(cluster=cluster or None,
                                       partitions=text(lookup(resource.document, "spec.partitions")) or None),
    )  # fmt: skip


def _kafka_connector(resource: _Resource, findings: Findings) -> None:
    config = lookup(resource.document, "spec.config", {})
    values = {str(k): text(v) for k, v in config.items()} if isinstance(config, Mapping) else {}
    connector_class = text(lookup(resource.document, "spec.class"))
    if connector_class:
        analyze(Connector(resource.name, connector_class, values), findings)


def _arn(findings: Findings, value: str) -> Dataset | None:
    return findings.context.resolver.from_uri(value) if value else None


def _consumer(source_path: str, function_path: str, topics_path: str) -> Callable[[_Resource, Findings], None]:
    """Lambda event source mappings: the function reads the stream / queue."""

    def handle(resource: _Resource, findings: Findings) -> None:
        function = resource.render(function_path) or None
        line = _line(resource, findings)
        sources = [_arn(findings, resource.get(source_path))]
        sources += [Dataset("kafka", t, K.STREAM) for t in split_list(lookup(resource.document, topics_path))]
        for dataset in (d for d in sources if d is not None):
            findings.access(
                dataset, AccessMode.READ, line, detector="kubernetes.event_source", snippet=f"{resource.kind}",
                attributes=resource.attributes(function=function),
            )  # fmt: skip

    return handle


def _pipe(source_path: str, target_path: str) -> Callable[[_Resource, Findings], None]:
    def handle(resource: _Resource, findings: Findings) -> None:
        source, target = _arn(findings, resource.get(source_path)), _arn(findings, resource.get(target_path))
        if source is not None and target is not None:
            findings.transfer(
                source, target, _line(resource, findings), detector="kubernetes.pipe",
                snippet=f"{resource.kind} {resource.name}", attributes=resource.attributes(),
            )  # fmt: skip

    return handle


def _subscription(topic: Callable[[_Resource], str], prefix: str) -> Callable[[_Resource, Findings], None]:
    """Pub/Sub subscriptions; BigQuery and Cloud Storage subscriptions write the topic into a table / bucket."""

    def handle(resource: _Resource, findings: Findings) -> None:
        name = topic(resource)
        if not name:
            return
        source = Dataset("pubsub", name, K.STREAM)
        line = _line(resource, findings)
        attributes = resource.attributes(subscription=resource.name)
        targets: list[Dataset | None] = []
        for config in mappings(lookup(resource.document, f"{prefix}bigqueryConfig")):
            table = text(config.get("table")).replace(":", ".")
            targets.append(findings.context.resolver.table(".".join(table.split(".")[-2:]), "bigquery"))
        for config in mappings(lookup(resource.document, f"{prefix}cloudStorageConfig")):
            bucket = text(config.get("bucket")) or _reference(config.get("bucketRef"))
            targets.append(cloud_dataset("gs", bucket, K.OBJECT_STORE) if bucket else None)
        for config in mappings(lookup(resource.document, f"{prefix}pushConfig")):
            endpoint = text(config.get("pushEndpoint"))
            targets.append(findings.context.resolver.from_uri(endpoint) if endpoint else None)
        concrete = [t for t in targets if t is not None]
        for target in concrete:
            findings.transfer(
                source, target, line, detector="kubernetes.subscription", snippet=f"{resource.kind} {resource.name}",
                attributes=attributes,
            )  # fmt: skip
        if not concrete:
            findings.access(
                source, AccessMode.READ, line, detector="kubernetes.subscription",
                snippet=f"{resource.kind} {resource.name}", attributes=attributes,
            )  # fmt: skip

    return handle


def _table_ref(node: object) -> str:
    """Config Connector ``tableRef``: ``external: projects/p/datasets/d/tables/t`` or a BigQueryTable name."""
    if not isinstance(node, Mapping):
        return ""
    ref = node.get("tableRef", node)
    external = text(ref.get("external")) if isinstance(ref, Mapping) else ""
    match = re.search(r"datasets/([^/]+)/tables/([^/]+)", external)
    if match:
        return f"{match.group(1)}.{match.group(2)}"
    return external.replace(":", ".") or (text(ref.get("name")) if isinstance(ref, Mapping) else "")


def _bigquery_job(resource: _Resource, findings: Findings) -> None:
    resolver = findings.context.resolver
    line = _line(resource, findings)
    spec = lookup(resource.document, "spec", {})
    common = {"detector": "kubernetes.bigquery_job", "snippet": f"BigQueryJob {resource.name}",
              "attributes": resource.attributes()}  # fmt: skip

    def table(node: object) -> Dataset | None:
        name = _table_ref(node)
        return resolver.table(name, "bigquery") if name else None

    query = lookup(spec, "query", {})
    sql = text(query.get("query")) if isinstance(query, Mapping) else ""
    if sql:
        destination = table(query.get("destinationTable"))
        sql_line = findings.line(sql.splitlines()[0])
        mapped = findings.sql(sql, sql_line, detector="kubernetes.bigquery_job", system="bigquery")
        if destination is not None:
            findings.access(destination, AccessMode.WRITE, line, **common)  # type: ignore[arg-type]
            for access in (a for a in mapped.accesses if a.mode.reads):
                findings.flow(access.dataset, destination, sql_line, detector="kubernetes.bigquery_job",
                              confidence=Confidence.HIGH)  # fmt: skip
    load = lookup(spec, "load", {})
    for uri in split_list(load.get("sourceUris")) if isinstance(load, Mapping) else ():
        source, target = resolver.from_uri(uri), table(load.get("destinationTable"))
        if source is not None and target is not None:
            findings.transfer(source, target, line, **common)  # type: ignore[arg-type]
    extract = lookup(spec, "extract", {})
    for uri in split_list(extract.get("destinationUris")) if isinstance(extract, Mapping) else ():
        source, target = table(extract.get("sourceTable")), resolver.from_uri(uri)
        if source is not None and target is not None:
            findings.transfer(source, target, line, **common)  # type: ignore[arg-type]
    copy = lookup(spec, "copy", {})
    if isinstance(copy, Mapping):
        target = table(copy.get("destinationTable"))
        for node in mappings(copy.get("sourceTables")):
            source = table(node)
            if source is not None and target is not None:
                findings.transfer(source, target, line, **common)  # type: ignore[arg-type]


def _sns_subscription(topic_path: str, endpoint_path: str) -> Callable[[_Resource, Findings], None]:
    def handle(resource: _Resource, findings: Findings) -> None:
        source, target = _arn(findings, resource.get(topic_path)), _arn(findings, resource.get(endpoint_path))
        if source is not None and target is not None:
            findings.transfer(
                source, target, _line(resource, findings), detector="kubernetes.subscription",
                confidence=Confidence.HIGH, snippet=f"{resource.kind} {resource.name}",
                attributes=resource.attributes(),
            )  # fmt: skip

    return handle


def _zalando(resource: _Resource, findings: Findings) -> None:
    databases = lookup(resource.document, "spec.databases", {})
    for database in databases if isinstance(databases, Mapping) else ():
        findings.access(
            Dataset("postgres", f"{resource.name}/{database}", K.DATABASE), AccessMode.REFERENCE,
            findings.line(f"{database}:"), detector="kubernetes.resource", snippet=f"postgresql {resource.name}",
            attributes=resource.attributes(),
        )  # fmt: skip


_HANDLERS: Final[dict[tuple[str, str, str], Callable[[_Resource, Findings], None]]] = {
    ("kafka.strimzi.io", "", "KafkaTopic"): _kafka_topic,
    ("kafka.strimzi.io", "", "KafkaConnector"): _kafka_connector,
    ("cnrm", "pubsub", "PubSubSubscription"): _subscription(lambda r: r.get("@topic"), "spec."),
    ("gcp", "pubsub", "Subscription"): _subscription(lambda r: r.get("spec.forProvider.topic"), "spec.forProvider."),
    ("cnrm", "bigquery", "BigQueryJob"): _bigquery_job,
    ("cnrm", "bigquery", "BigQueryTable"): _table,
    ("gcp", "bigquery", "Table"): _table,
    ("aws", "glue", "CatalogTable"): _table,
    ("ack", "lambda", "EventSourceMapping"): _consumer(
        "spec.eventSourceARN", "{spec.functionName|spec.functionRef.from.name}", "spec.topics"
    ),
    ("aws", "lambda", "EventSourceMapping"): _consumer(
        "spec.forProvider.eventSourceArn", "{spec.forProvider.functionName}", "spec.forProvider.topics"
    ),
    ("ack", "pipes", "Pipe"): _pipe("spec.source", "spec.target"),
    ("aws", "pipes", "Pipe"): _pipe("spec.forProvider.source", "spec.forProvider.target"),
    ("ack", "sns", "Subscription"): _sns_subscription("spec.topicARN", "spec.endpoint"),
    ("aws", "sns", "TopicSubscription"): _sns_subscription("spec.forProvider.topicArn", "spec.forProvider.endpoint"),
    ("acid.zalan.do", "", "postgresql"): _zalando,
}
