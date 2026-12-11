"""docker-compose files: services that run a data store."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import PurePosixPath
from typing import Any, Final

from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import AccessMode, Dataset, DatasetKind
from lineage_scanner.extractors.manifests.base import Findings, Interpreter, Part

K = DatasetKind
_IMAGES: Final[tuple[tuple[str, str, DatasetKind], ...]] = (
    ("postgis", "postgres", K.DATABASE), ("timescale", "postgres", K.DATABASE), ("postgres", "postgres", K.DATABASE),
    ("mariadb", "mysql", K.DATABASE), ("mysql", "mysql", K.DATABASE), ("mongo", "mongodb", K.DATABASE),
    ("redis", "redis", K.DATABASE), ("valkey", "redis", K.DATABASE), ("redpanda", "kafka", K.STREAM),
    ("kafka", "kafka", K.STREAM), ("rabbitmq", "amqp", K.QUEUE), ("clickhouse", "clickhouse", K.DATABASE),
    ("elasticsearch", "elasticsearch", K.DATABASE), ("opensearch", "opensearch", K.DATABASE),
    ("minio", "s3", K.OBJECT_STORE), ("localstack", "aws", K.OBJECT_STORE), ("azurite", "azure-blob", K.OBJECT_STORE),
    ("cassandra", "cassandra", K.DATABASE), ("scylla", "cassandra", K.DATABASE), ("neo4j", "neo4j", K.DATABASE),
    ("influxdb", "influxdb", K.DATABASE), ("questdb", "questdb", K.DATABASE), ("mssql", "sqlserver", K.DATABASE),
    ("oracle", "oracle", K.DATABASE), ("trino", "trino", K.DATABASE), ("nats", "nats", K.STREAM),
    ("pulsar", "pulsar", K.STREAM), ("kdb", "kdb", K.DATABASE), ("cockroach", "postgres", K.DATABASE),
    ("duckdb", "duckdb", K.DATABASE),
)  # fmt: skip


class ComposeInterpreter(Interpreter):
    name = "docker-compose"

    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool:
        name = PurePosixPath(file.relative_path).name.lower()
        return isinstance(document.get("services"), Mapping) and ("compose" in name or "docker" in name)

    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        for service, spec in document["services"].items():
            image = str(spec.get("image", "")) if isinstance(spec, Mapping) else ""
            base = image.rsplit("/", 1)[-1].split(":", 1)[0].lower()
            for marker, system, kind in _IMAGES:
                if marker in base:
                    findings.access(
                        Dataset(system, str(service), kind),
                        AccessMode.REFERENCE,
                        findings.line(image),
                        detector="config.docker_compose",
                        snippet=f"image: {image}",
                        attributes={"image": image, "service": str(service)},
                    )
                    break
        return (Part(document),)  # environment variables, commands ... still go through generic analysis
