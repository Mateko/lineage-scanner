"""Configuration files: YAML, JSON, TOML, INI, .properties, .env and XML.

Each parsed document is first offered to the document interpreters (CloudFormation / SAM, Kubernetes
custom resources, Kafka Connect connectors, docker-compose, dbt properties - see
:mod:`lineage_scanner.extractors.manifests`); whatever they leave goes through generic value
classification (URIs, connection strings, SQL, data paths, ``table:`` / ``topic:`` / ``bucket:`` keys,
``host`` + ``database`` groups, shell ``run:`` steps of CI pipelines).
"""

from __future__ import annotations

import configparser
import json
import re
import tomllib
import xml.etree.ElementTree as ET
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any, ClassVar, Final

import yaml

from lineage_scanner.analysis.code.literals import LiteralKind
from lineage_scanner.analysis.sql.detection import looks_like_sql
from lineage_scanner.analysis.sql.mapper import SqlContext
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import CONFIG_LANGUAGES, Language
from lineage_scanner.domain.models import AccessMode, Confidence, Dataset, DatasetKind, ExtractionResult
from lineage_scanner.domain.naming import has_data_extension, is_table_identifier
from lineage_scanner.extractors.base import Extractor, line_of
from lineage_scanner.extractors.manifests import DEFAULT_INTERPRETERS, Findings, Interpreter, Part, Tagged, plain
from lineage_scanner.extractors.shell import ShellCommandAnalyzer

_MAX_FINDINGS: Final = 500
_IGNORED_KEYS: Final = frozenset(
    {
        "$schema", "$id", "$ref", "homepage", "repository", "bugs", "license", "author", "authors",
        "description", "documentation", "funding", "icon", "logo", "image_url", "avatar", "help",
        "changelog", "issues", "source_code", "website", "xmlns", "schemalocation", "namespace",
    }
)  # fmt: skip
_TABLE_KEYS: Final = frozenset(
    {"table", "table_name", "tablename", "dbtable", "source_table", "target_table", "destination_table",
     "output_table", "input_table", "sink_table", "tables", "view", "collection"}
)  # fmt: skip
_TOPIC_KEYS: Final = frozenset(
    {
        "topic",
        "topics",
        "kafka_topic",
        "input_topic",
        "output_topic",
        "topic_name",
        "source_topic",
        "sink_topic",
        "subject",
        "stream",
        "channel",
    }
)
_BUCKET_KEYS: Final = frozenset({"bucket", "bucket_name", "s3_bucket", "gcs_bucket", "container", "container_name"})
_QUEUE_KEYS: Final = frozenset({"queue", "queue_name", "queue_url", "queueurl", "sqs_queue", "exchange"})
_SQL_KEYS: Final = re.compile(r"sql|query|statement|ddl|dml", re.IGNORECASE)
_RUN_KEYS: Final = frozenset(
    {"run", "script", "command", "commands", "entrypoint", "cmd", "before_script", "after_script", "args"}
)
_READ_WORDS: Final = frozenset(
    {
        "source",
        "sources",
        "input",
        "inputs",
        "from",
        "read",
        "reader",
        "origin",
        "upstream",
        "consume",
        "consumer",
        "subscribe",
        "in",
        "src",
    }
)
_WRITE_WORDS: Final = frozenset(
    {
        "sink",
        "sinks",
        "target",
        "output",
        "outputs",
        "dest",
        "destination",
        "write",
        "writer",
        "export",
        "downstream",
        "produce",
        "producer",
        "publish",
        "out",
        "dst",
    }
)
_ENV_DEFAULT: Final = re.compile(r"\$\{(?P<name>[A-Za-z_][\w.]*)(?::?-(?P<default>[^}]*))?\}")
_HOST_KEYS: Final = ("host", "hostname", "server", "address", "endpoint")
_DB_KEYS: Final = ("database", "dbname", "db", "database_name", "initial_catalog")
_SYSTEM_KEYS: Final = ("driver", "type", "engine", "dialect", "adapter", "provider", "kind", "vendor", "protocol")
_SYSTEMS: Final = (
    ("postgres", "postgres"), ("psycopg", "postgres"), ("pgsql", "postgres"), ("mysql", "mysql"),
    ("mariadb", "mysql"), ("sqlserver", "sqlserver"), ("mssql", "sqlserver"), ("oracle", "oracle"),
    ("sqlite", "sqlite"), ("snowflake", "snowflake"), ("redshift", "redshift"), ("bigquery", "bigquery"),
    ("mongo", "mongodb"), ("redis", "redis"), ("clickhouse", "clickhouse"), ("kafka", "kafka"),
    ("cassandra", "cassandra"), ("databricks", "databricks"), ("trino", "trino"), ("duckdb", "duckdb"),
)  # fmt: skip


@dataclass(frozen=True, slots=True)
class _Entry:
    keys: tuple[str, ...]
    value: str

    @property
    def key(self) -> str:
        return self.keys[-1].lower() if self.keys else ""


class _TolerantLoader(yaml.SafeLoader):
    """SafeLoader that keeps unknown local tags (CloudFormation ``!Ref``, Ansible ``!vault`` ...) as :class:`Tagged`."""


def _construct_unknown(loader: yaml.SafeLoader, suffix: str, node: yaml.Node) -> Any:
    value: Any = None
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    elif isinstance(node, yaml.MappingNode):
        value = loader.construct_mapping(node, deep=True)
    return Tagged(f"!{suffix}", value)


_TolerantLoader.add_multi_constructor("!", _construct_unknown)


class ConfigFileExtractor(Extractor):
    name = "config"
    priority = 5
    interpreters: ClassVar[tuple[Interpreter, ...]] = DEFAULT_INTERPRETERS

    def supports(self, file: SourceFile, head: str) -> bool:
        return file.language in CONFIG_LANGUAGES

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        result = self.new_result(file)
        findings = Findings(self, file, content, result)
        parts: list[Part] = []
        for document in _parse(file.language, content):
            interpreter = (
                next((i for i in self.interpreters if i.matches(document, file)), None)
                if isinstance(document, Mapping)
                else None
            )
            parts.extend((Part(document),) if interpreter is None else interpreter.interpret(document, findings))
        for part in parts:
            start = len(result.accesses)
            node = plain(part.node) if file.language is Language.YAML else part.node  # only YAML has tags
            for entry in _walk(node, ()):
                if len(result.accesses) >= _MAX_FINDINGS:
                    break
                self._entry(file, content, entry, result)
            self._host_groups(file, content, node, result)
            if part.unit is not None:
                result.accesses[start:] = [findings.within_unit(a, part.unit) for a in result.accesses[start:]]
        return result.deduplicated()

    # ------------------------------------------------------------- entries
    def _entry(self, file: SourceFile, content: str, entry: _Entry, result: ExtractionResult) -> None:
        if entry.key in _IGNORED_KEYS or not entry.value.strip():
            return
        value = _expand_env(entry.value.strip())
        line = line_of(content, entry.value.strip()[:80])
        mode = _mode_hint(entry.keys)
        if entry.key in _RUN_KEYS and file.language is Language.YAML:
            self._shell(file, value, line, result)
            return
        if _SQL_KEYS.search(entry.key) and looks_like_sql(value):
            self._sql(file, value, line, result)
            return
        typed = self._typed(entry, value)
        if typed is not None:
            result.accesses.append(
                self.access(
                    file,
                    typed,
                    mode,
                    line,
                    detector="config.key",
                    snippet=f"{'.'.join(entry.keys)}: {value}",
                    attributes={"key": ".".join(entry.keys)},
                )
            )
            return
        finding = self.context.classifier.classify(value)
        if finding is None and has_data_extension(value) and "/" in value and " " not in value:
            dataset = self.context.resolver.file(value)
            confidence = Confidence.MEDIUM
        elif finding is not None and finding.kind is LiteralKind.SQL:
            self._sql(file, value, line, result)
            return
        elif finding is not None and finding.dataset is not None:
            dataset = finding.dataset
            confidence = Confidence.HIGH if finding.kind is LiteralKind.URI else Confidence.MEDIUM
        else:
            return
        if dataset is not None:
            result.accesses.append(
                self.access(
                    file,
                    dataset,
                    mode,
                    line,
                    detector=f"config.{_kind_label(dataset)}",
                    confidence=confidence,
                    snippet=f"{'.'.join(entry.keys)}: {value}",
                    attributes={"key": ".".join(entry.keys)},
                )
            )

    def _typed(self, entry: _Entry, value: str) -> Dataset | None:
        key = entry.key
        path = ".".join(entry.keys).lower()
        if " " in value or len(value) > 256:
            return None
        if key in _TABLE_KEYS and is_table_identifier(value):
            return self.context.resolver.table(value, "mongodb" if key == "collection" else None)
        if key in _TOPIC_KEYS and is_table_identifier(value.replace("-", "_").replace("/", ".")):
            system = "kafka" if "kafka" in path or "topic" in key else "stream"
            return Dataset(system, value, DatasetKind.STREAM)
        if key in _BUCKET_KEYS and re.fullmatch(r"[\w.\-{}]+", value):
            scheme = "gs" if "gcs" in path or "google" in path else "abfs" if "azure" in path else "s3"
            return Dataset(f"{scheme}://{value}", "/", DatasetKind.OBJECT_STORE)
        if key in _QUEUE_KEYS and re.fullmatch(r"[\w.\-:/{}]+", value):
            return self.context.resolver.resolve(value, DatasetKind.QUEUE, system="queue")
        return None

    def _sql(self, file: SourceFile, sql: str, line: int, result: ExtractionResult) -> None:
        context = SqlContext(
            self.job(file), file.relative_path, line, "config.sql", Confidence.HIGH, relative_lines=True
        )
        findings = self.context.sql.map_sql(sql, context)
        result.accesses.extend(findings.accesses)
        result.flows.extend(findings.flows)

    def _shell(self, file: SourceFile, script: str, line: int, result: ExtractionResult) -> None:
        analyzer = ShellCommandAnalyzer(self.context.resolver, self.context.sql, self.context.classifier)
        findings = analyzer.analyze(script, self.job(file), file.relative_path, first_line=line)
        result.accesses.extend(findings.accesses)
        result.flows.extend(findings.flows)

    def _host_groups(self, file: SourceFile, content: str, document: Any, result: ExtractionResult) -> None:
        for keys, mapping in _mappings(document, ()):
            lowered = {str(k).lower(): v for k, v in mapping.items()}
            host = next((str(lowered[k]) for k in _HOST_KEYS if isinstance(lowered.get(k), str)), None)
            database = next((str(lowered[k]) for k in _DB_KEYS if isinstance(lowered.get(k), str | int)), None)
            if not host or not database or "://" in host:
                continue
            hint = " ".join(str(lowered.get(k, "")) for k in _SYSTEM_KEYS).lower() + " " + ".".join(keys).lower()
            system = next((s for marker, s in _SYSTEMS if marker in hint), "database")
            port = lowered.get("port")
            name = _expand_env(host) + (f":{port}" if isinstance(port, int | str) and port else "")
            dataset = Dataset(system, f"{name}/{_expand_env(database)}", DatasetKind.DATABASE)
            result.accesses.append(
                self.access(
                    file,
                    dataset,
                    AccessMode.REFERENCE,
                    line_of(content, host),
                    detector="config.database",
                    snippet=f"{'.'.join(keys)}: host={host} database={database}",
                    attributes={"key": ".".join(keys)},
                )
            )


# ------------------------------------------------------------------ parsing
def _parse(language: Language, content: str) -> Iterator[Any]:
    try:
        match language:
            case Language.YAML:
                yield from (doc for doc in yaml.load_all(content, Loader=_TolerantLoader) if doc is not None)
            case Language.JSON:
                yield _json(content)
            case Language.TOML:
                yield tomllib.loads(content)
            case Language.INI:
                yield _ini(content)
            case Language.PROPERTIES | Language.DOTENV:
                yield _key_values(content)
            case Language.XML:
                yield from _xml(content)
            case _:
                return
    except (yaml.YAMLError, ValueError, tomllib.TOMLDecodeError, ET.ParseError, configparser.Error, RecursionError):
        yield _key_values(content)


def _json(content: str) -> Any:
    try:
        return json.loads(content)
    except json.JSONDecodeError:
        stripped = re.sub(r"(?m)^\s*//.*$|/\*[\s\S]*?\*/", "", content)
        return json.loads(re.sub(r",(\s*[}\]])", r"\1", stripped))


def _ini(content: str) -> dict[str, Any]:
    parser = configparser.ConfigParser(interpolation=None, strict=False)
    try:
        parser.read_string(content)
    except configparser.MissingSectionHeaderError:
        return _key_values(content)
    return {section: dict(parser.items(section)) for section in parser.sections()}


def _key_values(content: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in content.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";", "!", "//")):
            continue
        line = line.removeprefix("export ").strip()
        match = re.match(r"^([\w.\-\[\]]+)\s*[=:]\s*(.*)$", line)
        if match:
            values[match.group(1)] = match.group(2).strip().strip("'\"")
    return values


def _xml(content: str) -> Iterator[Any]:
    root = ET.fromstring(content)  # noqa: S314 - stdlib parser does not resolve external entities
    yield _element(root)


def _element(element: ET.Element) -> dict[str, Any]:
    tag = element.tag.rsplit("}", 1)[-1]
    node: dict[str, Any] = {f"@{k.rsplit('}', 1)[-1]}": v for k, v in element.attrib.items()}
    text = (element.text or "").strip()
    if text:
        label = element.attrib.get("name") or element.attrib.get("key") or element.attrib.get("id") or tag
        node[label if label != tag else "#text"] = text
    children: dict[str, list[Any]] = {}
    for child in element:
        child_tag = child.tag.rsplit("}", 1)[-1] if isinstance(child.tag, str) else "node"
        children.setdefault(child_tag, []).append(_element(child))
    node.update({k: v[0] if len(v) == 1 else v for k, v in children.items()})
    return {tag: node}


def _walk(node: Any, keys: tuple[str, ...]) -> Iterator[_Entry]:
    if isinstance(node, dict):
        for key, value in node.items():
            label = str(key).lstrip("@")
            if label == "#text":
                yield from _walk(value, keys)
            else:
                yield from _walk(value, (*keys, label))
    elif isinstance(node, list):
        for item in node:
            yield from _walk(item, keys)
    elif isinstance(node, str):
        yield _Entry(keys, node)


def _mappings(node: Any, keys: tuple[str, ...]) -> Iterator[tuple[tuple[str, ...], Mapping[Any, Any]]]:
    if isinstance(node, dict):
        yield keys, node
        for key, value in node.items():
            yield from _mappings(value, (*keys, str(key)))
    elif isinstance(node, list):
        for item in node:
            yield from _mappings(item, keys)


def _expand_env(value: str) -> str:
    return _ENV_DEFAULT.sub(lambda m: m.group("default") if m.group("default") else "{" + m.group("name") + "}", value)


def _mode_hint(keys: tuple[str, ...]) -> AccessMode:
    words = set(re.split(r"[._\-\s]+", ".".join(keys[-2:]).lower()))
    if words & _WRITE_WORDS:
        return AccessMode.WRITE
    if words & _READ_WORDS:
        return AccessMode.READ
    return AccessMode.REFERENCE


def _kind_label(dataset: Dataset) -> str:
    return "uri" if dataset.kind is not DatasetKind.FILE else "path"
