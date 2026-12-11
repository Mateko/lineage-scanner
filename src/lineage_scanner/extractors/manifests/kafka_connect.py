"""Kafka Connect connectors: which tables, buckets and indexes feed or drain which topics.

A connector configuration is a declarative pipeline - Debezium turns ``inventory.orders`` into the topic
``<topic.prefix>.inventory.orders``, a JDBC sink writes topic ``orders`` into the table named by
``table.name.format`` - so the lineage follows from the configuration alone. The rules here are the
documented defaults of the connectors; single message transforms that rename topics (``RegexRouter``,
Debezium's ``ByLogicalTableRouter``) are applied, other routing transforms lower the confidence.
Configurations come as REST payloads (``{"name": ..., "config": {...}}``), flat JSON / ``.properties``
files, or Strimzi ``KafkaConnector`` resources.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Final

from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import AccessMode, Confidence, Dataset, DatasetKind
from lineage_scanner.extractors.manifests.base import Findings, Interpreter, Part, split_list, text

DETECTOR: Final = "kafka_connect"
_LITERAL: Final = re.compile(r"^[\w\-$#]+(?:\\?\.[\w\-$#]+)*$")
_DEBEZIUM: Final = re.compile(r"^io\.debezium\.connector\.(?P<engine>\w+)\.", re.IGNORECASE)
_ENGINES: Final = {
    "postgresql": "postgres", "mysql": "mysql", "mariadb": "mysql", "sqlserver": "sqlserver", "oracle": "oracle",
    "db2": "db2", "mongodb": "mongodb", "vitess": "mysql", "informix": "informix", "spanner": "spanner",
}  # fmt: skip


@dataclass(frozen=True, slots=True)
class Connector:
    name: str
    connector_class: str
    config: Mapping[str, str]

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> Connector | None:
        nested = document.get("config")
        config = nested if isinstance(nested, Mapping) and "connector.class" in nested else document
        connector_class = text(config.get("connector.class"))
        if not connector_class:
            return None
        values = {str(k): text(v) for k, v in config.items() if text(v)}
        return cls(text(document.get("name")) or values.get("name", ""), connector_class, values)

    @property
    def family(self) -> str:
        return self.connector_class.rsplit(".", 1)[-1].lower()

    def get(self, *keys: str, default: str = "") -> str:
        return next((self.config[k] for k in keys if self.config.get(k)), default)


class KafkaConnectInterpreter(Interpreter):
    name = "kafka-connect"

    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool:
        return Connector.from_document(document) is not None

    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        connector = Connector.from_document(document)
        if connector is not None:
            analyze(connector, findings)
        return ()


def analyze(connector: Connector, findings: Findings) -> None:
    """Record the lineage one connector implements."""
    analysis = _Analysis(connector, findings)
    handler = next((h for matches, h in _HANDLERS if matches(connector)), _generic)
    with findings.unit(f"connector/{connector.name or connector.connector_class}"):
        handler(analysis)


# ------------------------------------------------------------------ analysis
class _Analysis:
    def __init__(self, connector: Connector, findings: Findings) -> None:
        self.connector = connector
        self.findings = findings
        self.resolver = findings.context.resolver
        self._routes = list(_routes(connector))

    def attributes(self, **extra: str | None) -> dict[str, str | None]:
        return {"connector": self.connector.name or None, "connector_class": self.connector.connector_class, **extra}

    def line(self, *needles: object) -> int:
        return self.findings.line(*needles, self.connector.connector_class)

    def topic(self, name: str) -> tuple[Dataset, float]:
        """The topic records end up in after routing transforms, and how sure that is."""
        routed, certain = name, True
        for route in self._routes:
            routed, certain = route(routed, certain)
        return Dataset("kafka", routed, DatasetKind.STREAM), Confidence.HIGH if certain else Confidence.MEDIUM

    def move(self, source: Dataset, target: Dataset, needle: object, confidence: float = Confidence.HIGH) -> None:
        self.findings.transfer(
            source, target, self.line(needle), detector=DETECTOR, confidence=confidence,
            snippet=f"{self.connector.connector_class}: {source.name} -> {target.name}", attributes=self.attributes(),
        )  # fmt: skip

    def touch(self, dataset: Dataset | None, mode: AccessMode, needle: object, **extra: str | None) -> None:
        if dataset is not None:
            self.findings.access(
                dataset, mode, self.line(needle), detector=DETECTOR, confidence=Confidence.HIGH,
                snippet=f"{self.connector.connector_class}", attributes=self.attributes(**extra),
            )  # fmt: skip

    def table(self, name: str, system: str | None = None) -> Dataset | None:
        return self.resolver.table(name, system)

    def sink_topics(self) -> list[str]:
        """Literal topics only: a ``topics.regex`` subscription names no dataset."""
        return split_list(self.connector.get("topics"))


def _literal(entries: str) -> tuple[list[str], list[str]]:
    """Split a Debezium include list into literal identifiers and patterns."""
    literal: list[str] = []
    patterns: list[str] = []
    for entry in split_list(entries):
        (literal if _LITERAL.match(entry) else patterns).append(entry.replace("\\.", "."))
    return literal, patterns


def _debezium(analysis: _Analysis) -> None:
    connector = analysis.connector
    match = _DEBEZIUM.match(connector.connector_class)
    engine = _ENGINES.get(match.group("engine").lower(), match.group("engine").lower()) if match else "database"
    prefix = connector.get("topic.prefix", "database.server.name")
    host = connector.get("database.hostname", "mongodb.hosts", "mongodb.connection.string")
    port = connector.get("database.port")
    databases = split_list(connector.get("database.dbname", "database.names", "database.include.list"))
    keys = ("collection.include.list", "collection.whitelist") if engine == "mongodb" else ()
    tables, patterns = _literal(connector.get(*keys, "table.include.list", "table.whitelist"))
    if host or databases:
        location = host + (f":{port}" if port and host else "")
        name = location + (f"/{databases[0]}" if len(databases) == 1 else "")
        server = analysis.resolver.from_uri(host) if "://" in host else None
        analysis.touch(
            server or Dataset(engine, name or "default", DatasetKind.DATABASE), AccessMode.REFERENCE,
            host or databases[0], tables=", ".join(patterns) or None,
        )  # fmt: skip
    for table in tables:
        topic_name = ".".join(p for p in (prefix, databases[0] if engine == "sqlserver" and len(databases) == 1
                                         else "", table) if p)  # fmt: skip
        source = analysis.table(table, "mongodb" if engine == "mongodb" else None)
        topic, confidence = analysis.topic(topic_name)
        if source is not None:
            analysis.move(source, topic, table, confidence)


def _jdbc_source(analysis: _Analysis) -> None:
    connector = analysis.connector
    url = connector.get("connection.url")
    analysis.touch(analysis.resolver.from_uri(url) if url else None, AccessMode.REFERENCE, url)
    prefix = connector.get("topic.prefix")
    query = connector.get("query")
    if query:
        topic, confidence = analysis.topic(prefix or connector.name)
        line = analysis.line(query.splitlines()[0])
        analysis.touch(topic, AccessMode.WRITE, query.splitlines()[0])
        for access in analysis.findings.sql(query, line, detector=DETECTOR).accesses:
            if access.mode.reads:
                analysis.findings.flow(access.dataset, topic, line, detector=DETECTOR, confidence=confidence)
        return
    for table in split_list(connector.get("table.whitelist", "table.include.list")):
        source = analysis.table(table)
        topic, confidence = analysis.topic(f"{prefix}{table}")
        if source is not None:
            analysis.move(source, topic, table, confidence)


def _mongo_source(analysis: _Analysis) -> None:
    connector = analysis.connector
    database, collection = connector.get("database"), connector.get("collection")
    if not (database and collection):
        _generic(analysis)
        return
    source = analysis.table(f"{database}.{collection}", "mongodb")
    topic, confidence = analysis.topic(".".join(p for p in (connector.get("topic.prefix"), database, collection) if p))
    if source is not None:
        analysis.move(source, topic, collection, confidence)


def _mirror(analysis: _Analysis) -> None:
    alias = analysis.connector.get("source.cluster.alias")
    identity = "Identity" in analysis.connector.get("replication.policy.class")
    for name in _literal(analysis.connector.get("topics"))[0]:
        target = name if identity or not alias else f"{alias}.{name}"
        analysis.move(Dataset("kafka", name, DatasetKind.STREAM), Dataset("kafka", target, DatasetKind.STREAM), name)


def _file_source(analysis: _Analysis) -> None:
    path, topic_name = analysis.connector.get("file"), analysis.connector.get("topic")
    source = analysis.resolver.file(path) if path else None
    if source is not None and topic_name:
        analysis.move(source, analysis.topic(topic_name)[0], path)
    else:
        _generic(analysis)


# --------------------------------------------------------------------- sinks
_SinkTarget = Callable[[_Analysis, str, str], Dataset | None]
"""(analysis, original topic, routed topic) -> where the sink writes that topic."""


def _sink(target: _SinkTarget, default_confidence: float = Confidence.HIGH) -> Callable[[_Analysis], None]:
    def handle(analysis: _Analysis) -> None:
        for name in analysis.sink_topics():
            routed, confidence = analysis.topic(name)
            dataset = target(analysis, name, routed.name)
            source = Dataset("kafka", name, DatasetKind.STREAM)
            if dataset is None:
                analysis.touch(source, AccessMode.READ, name)
            else:
                analysis.move(source, dataset, name, min(confidence, default_confidence))

    return handle


def _jdbc_target(analysis: _Analysis, _topic: str, routed: str) -> Dataset | None:
    connector = analysis.connector
    url = connector.get("connection.url")
    analysis.touch(analysis.resolver.from_uri(url) if url else None, AccessMode.REFERENCE, url)
    if "debezium" in connector.connector_class.lower():  # Debezium's default naming strategy: dots -> underscores
        routed = routed.replace(".", "_")
    return analysis.table(connector.get("table.name.format", "collection.name.format", default="${topic}")
                          .replace("${topic}", routed))  # fmt: skip


def _bucket_target(scheme: str, key: str) -> _SinkTarget:
    def target(analysis: _Analysis, _topic: str, routed: str) -> Dataset | None:
        bucket = analysis.connector.get(key)
        directory = analysis.connector.get("topics.dir", default="topics").strip("/")
        return analysis.resolver.from_uri(f"{scheme}://{bucket}/{directory}/{routed}") if bucket else None

    return target


def _mapped(value: str) -> dict[str, str]:
    pairs = (item.split(":", 1) for item in split_list(value) if ":" in item)
    return {topic.strip(): table.strip() for topic, table in pairs}


def _sanitized(topic: str) -> str:
    return re.sub(r"\W", "_", topic)


def _bigquery_target(analysis: _Analysis, topic: str, routed: str) -> Dataset | None:
    connector = analysis.connector
    table = _mapped(connector.get("topic2TableMap", "topic2table.map")).get(topic) or _sanitized(routed)
    dataset = connector.get("defaultDataset", "datasets").split("=")[-1]  # legacy `datasets=.*=name`
    return analysis.table(f"{dataset}.{table}" if dataset else table, "bigquery")  # `dataset.table`, as Terraform


def _snowflake_target(analysis: _Analysis, topic: str, routed: str) -> Dataset | None:
    connector = analysis.connector
    table = _mapped(connector.get("snowflake.topic2table.map")).get(topic) or _sanitized(routed)
    parts = [connector.get("snowflake.database.name"), connector.get("snowflake.schema.name"), table]
    return analysis.table(".".join(p for p in parts if p), "snowflake")


def _search_target(analysis: _Analysis, _topic: str, routed: str) -> Dataset | None:
    url = split_list(analysis.connector.get("connection.url"))
    host = re.sub(r"^\w+://", "", url[0]).split("/", 1)[0] if url else "default"
    return Dataset("elasticsearch", f"{host}/{routed.lower()}", DatasetKind.TABLE)


def _mongo_target(analysis: _Analysis, topic: str, routed: str) -> Dataset | None:
    connector = analysis.connector
    collection = connector.get(f"topic.override.{topic}.collection", "collection", default=routed)
    database = connector.get(f"topic.override.{topic}.database", "database")
    return analysis.table(f"{database}.{collection}" if database else collection, "mongodb")


def _http_target(analysis: _Analysis, _topic: str, _routed: str) -> Dataset | None:
    url = analysis.connector.get("http.api.url", "http.url")
    return analysis.resolver.from_uri(url) if url else None


def _file_target(analysis: _Analysis, _topic: str, _routed: str) -> Dataset | None:
    path = analysis.connector.get("file")
    return analysis.resolver.file(path) if path else None


def _generic(analysis: _Analysis) -> None:
    connector = analysis.connector
    for name in analysis.sink_topics():
        analysis.touch(Dataset("kafka", name, DatasetKind.STREAM), AccessMode.READ, name)
    for name in split_list(connector.get("kafka.topic", "topic", "topic.prefix")):
        analysis.touch(analysis.topic(name)[0], AccessMode.WRITE, name)
    for key in ("connection.url", "connection.uri", "connection.string"):
        url = connector.get(key)
        analysis.touch(analysis.resolver.from_uri(url) if url else None, AccessMode.REFERENCE, url)


def _is(*markers: str, sink: bool | None = None) -> Callable[[Connector], bool]:
    def matches(connector: Connector) -> bool:
        lowered = connector.connector_class.lower()
        if sink is not None and ("sink" in connector.family) != sink:
            return False
        return any(marker in lowered for marker in markers)

    return matches


_HANDLERS: Final[tuple[tuple[Callable[[Connector], bool], Callable[[_Analysis], None]], ...]] = (
    (_is("jdbc", sink=True), _sink(_jdbc_target)),
    (lambda c: _DEBEZIUM.match(c.connector_class) is not None and "sink" not in c.family, _debezium),
    (_is("jdbc", sink=False), _jdbc_source),
    (_is(".s3.", "s3sink", sink=True), _sink(_bucket_target("s3", "s3.bucket.name"))),
    (_is(".gcs.", "gcssink", sink=True), _sink(_bucket_target("gs", "gcs.bucket.name"))),
    (_is("bigquery", sink=True), _sink(_bigquery_target, Confidence.MEDIUM)),
    (_is("snowflake", sink=True), _sink(_snowflake_target, Confidence.MEDIUM)),
    (_is("elasticsearch", "opensearch", sink=True), _sink(_search_target)),
    (_is("mongo", sink=True), _sink(_mongo_target)),
    (_is("http", sink=True), _sink(_http_target)),
    (_is("filestreamsink", sink=True), _sink(_file_target)),
    (_is("mongo", sink=False), _mongo_source),
    (_is("mirrorsourceconnector"), _mirror),
    (_is("filestreamsource"), _file_source),
)


# ------------------------------------------------------------------ routing
_Route = Callable[[str, bool], tuple[str, bool]]


def _routes(connector: Connector) -> Iterator[_Route]:
    """Topic-renaming single message transforms, in configuration order."""
    for alias in split_list(connector.get("transforms")):
        kind = connector.get(f"transforms.{alias}.type")
        if not re.search(r"Router|Topic", kind):
            continue
        pattern = connector.get(f"transforms.{alias}.regex", f"transforms.{alias}.topic.regex")
        replacement = connector.get(f"transforms.{alias}.replacement", f"transforms.{alias}.topic.replacement")
        exact = bool(pattern) and ("RegexRouter" in kind or "ByLogicalTableRouter" in kind)
        exact = exact and not connector.get(f"transforms.{alias}.predicate")
        yield _regex_route(pattern, replacement) if exact else _unknown_route


def _regex_route(pattern: str, replacement: str) -> _Route:
    try:
        compiled = re.compile(pattern)
    except re.error:
        return _unknown_route
    python = re.sub(r"\$(\d+)", r"\\g<\1>", replacement.replace("\\", "\\\\"))

    def route(topic: str, certain: bool) -> tuple[str, bool]:
        if compiled.fullmatch(topic) is None:
            return topic, certain
        try:
            return compiled.sub(python, topic, count=1), certain
        except (re.error, IndexError):
            return topic, False

    return route


def _unknown_route(topic: str, _certain: bool) -> tuple[str, bool]:
    return topic, False
