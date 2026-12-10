"""OpenAPI / Swagger (HTTP APIs) and AsyncAPI (event streams) specifications."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from typing import Any, Final

import yaml

from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import AccessMode, Dataset, DatasetKind, ExtractionResult
from lineage_scanner.domain.naming import templatize_url_path
from lineage_scanner.extractors.base import Extractor, line_of

_HTTP_METHODS: Final = ("get", "put", "post", "delete", "options", "head", "patch", "trace")
_ASYNC_SYSTEMS: Final[dict[str, str]] = {
    "kafka": "kafka", "kafka-secure": "kafka", "amqp": "amqp", "amqps": "amqp", "mqtt": "mqtt",
    "nats": "nats", "pulsar": "pulsar", "sqs": "sqs", "sns": "sns", "googlepubsub": "pubsub",
    "ws": "ws", "wss": "wss", "redis": "redis", "jms": "jms", "solace": "solace",
}  # fmt: skip


class ApiSpecExtractor(Extractor):
    name = "api_spec"
    priority = 30

    def supports(self, file: SourceFile, head: str) -> bool:
        if file.language not in {Language.YAML, Language.JSON}:
            return False
        lowered = head.lower()
        return any(marker in lowered for marker in ("openapi", "swagger", "asyncapi")) and (
            "paths" in lowered or "channels" in lowered
        )

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        result = self.new_result(file)
        try:
            document = json.loads(content) if file.language is Language.JSON else yaml.safe_load(content)
        except (json.JSONDecodeError, yaml.YAMLError):
            return result
        if not isinstance(document, dict):
            return result
        if "asyncapi" in document:
            self._asyncapi(file, content, document, result)
        else:
            self._openapi(file, content, document, result)
        return result.deduplicated()

    def _openapi(self, file: SourceFile, content: str, spec: Mapping[str, Any], result: ExtractionResult) -> None:
        bases = list(_servers(spec))
        version = str(spec.get("openapi") or spec.get("swagger") or "")
        for path, operations in (spec.get("paths") or {}).items():
            if not isinstance(operations, dict):
                continue
            for method in (m for m in operations if m.lower() in _HTTP_METHODS):
                for base in bases or [""]:
                    dataset = self._endpoint(base, str(path))
                    if dataset is None:
                        continue
                    operation = operations[method] if isinstance(operations[method], dict) else {}
                    result.accesses.append(
                        self.access(
                            file,
                            dataset,
                            AccessMode.REFERENCE,
                            line_of(content, str(path)),
                            detector="openapi.operation",
                            snippet=f"{method.upper()} {path}",
                            attributes={
                                "http_method": method.upper(),
                                "role": "provides",
                                "operation_id": operation.get("operationId"),
                                "spec_version": version,
                            },
                        )
                    )

    def _endpoint(self, base: str, path: str) -> Dataset | None:
        if base.startswith(("http://", "https://")):
            return self.context.resolver.from_uri(base.rstrip("/") + "/" + path.lstrip("/"))
        prefix = base.rstrip("/") if base.startswith("/") else ""
        return Dataset("endpoint", templatize_url_path(prefix + "/" + path.lstrip("/")).lstrip("/"), DatasetKind.API)

    def _asyncapi(self, file: SourceFile, content: str, spec: Mapping[str, Any], result: ExtractionResult) -> None:
        servers = spec.get("servers") or {}
        system, host = "stream", ""
        if isinstance(servers, dict) and servers:
            first = next(iter(servers.values()))
            if isinstance(first, dict):
                system = _ASYNC_SYSTEMS.get(str(first.get("protocol", "")).lower(), "stream")
                host = str(first.get("url") or first.get("host") or "")
        namespace = f"{system}://{host}" if host and "://" not in host else (host or system)
        for channel, definition in (spec.get("channels") or {}).items():
            address = str(definition.get("address") or channel) if isinstance(definition, dict) else str(channel)
            mode = _async_mode(definition)
            dataset = Dataset(namespace, address, DatasetKind.STREAM)
            result.accesses.append(
                self.access(
                    file,
                    dataset,
                    mode,
                    line_of(content, str(channel)),
                    detector="asyncapi.channel",
                    snippet=f"channel {address}",
                    attributes={"role": "provides"},
                )
            )


def _servers(spec: Mapping[str, Any]) -> Iterator[str]:
    for server in spec.get("servers") or []:
        if isinstance(server, dict) and server.get("url"):
            url = str(server["url"])
            for name, variable in (server.get("variables") or {}).items():
                if isinstance(variable, dict) and "default" in variable:
                    url = url.replace("{" + name + "}", str(variable["default"]))
            yield url
    if spec.get("host"):
        scheme = (spec.get("schemes") or ["https"])[0]
        yield f"{scheme}://{spec['host']}{spec.get('basePath', '')}"
    elif spec.get("basePath"):
        yield str(spec["basePath"])


def _async_mode(definition: Any) -> AccessMode:
    if not isinstance(definition, dict):
        return AccessMode.REFERENCE
    publishes, subscribes = "publish" in definition, "subscribe" in definition
    if publishes and subscribes:
        return AccessMode.READ_WRITE
    if subscribes:
        return AccessMode.WRITE  # AsyncAPI 2: "subscribe" = the application sends messages
    if publishes:
        return AccessMode.READ
    return AccessMode.REFERENCE
