"""OpenAPI / Swagger (HTTP APIs) and AsyncAPI (event streams) specifications.

Every endpoint and channel is a dataset; its fields are those of the payloads the specification declares (see
:mod:`lineage_scanner.analysis.payloads`): of an endpoint, what ``GET`` returns, then what the other operations
send and return (successful responses only); of a channel, the payloads of its messages.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from typing import Any, Final

import yaml

from lineage_scanner.analysis.payloads import JsonSchemas, message_fields
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import (
    AccessMode,
    Dataset,
    DatasetKind,
    DatasetSchema,
    ExtractionResult,
    SchemaField,
    unique_fields,
)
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
        schemas = JsonSchemas(spec)
        for path, operations in (spec.get("paths") or {}).items():
            if not isinstance(operations, dict):
                continue
            fields = _path_fields(schemas, operations)
            for base in bases or [""]:
                dataset = self._endpoint(base, str(path))
                if dataset is not None and fields:
                    result.schemas.append(DatasetSchema(dataset, fields, file.relative_path, "openapi.schema"))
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
        schemas = JsonSchemas(spec)
        for channel, definition in (spec.get("channels") or {}).items():
            address = str(definition.get("address") or channel) if isinstance(definition, dict) else str(channel)
            mode = _async_mode(definition)
            dataset = Dataset(namespace, address, DatasetKind.STREAM)
            fields = _channel_fields(schemas, definition)
            if fields:
                result.schemas.append(DatasetSchema(dataset, fields, file.relative_path, "asyncapi.payload"))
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


def _path_fields(schemas: JsonSchemas, operations: Mapping[str, Any]) -> tuple[SchemaField, ...]:
    """What ``GET`` returns, then what the other operations send, then what they return."""
    reads: list[SchemaField] = []
    sends: list[SchemaField] = []
    returns: list[SchemaField] = []
    shared = operations.get("parameters")
    for method, operation in operations.items():
        if method.lower() not in _HTTP_METHODS or not isinstance(operation, Mapping):
            continue
        responses = operation.get("responses")
        answered = [
            f
            for code, response in (responses.items() if isinstance(responses, Mapping) else ())
            if str(code).startswith("2")
            for f in schemas.fields(_body_schema(schemas, response))
        ]
        (reads if method.lower() == "get" else returns).extend(answered)
        sends.extend(schemas.fields(_body_schema(schemas, operation.get("requestBody"))))
        for parameter in (*_items(shared), *_items(operation.get("parameters"))):  # Swagger 2 body parameters
            resolved = schemas.resolve(parameter)
            if resolved.get("in") == "body":
                sends.extend(schemas.fields(resolved.get("schema")))
    return unique_fields((*reads, *sends, *returns))


def _body_schema(schemas: JsonSchemas, body: object) -> object:
    """The schema of a request body or response: its JSON content first (OpenAPI 3), or ``schema`` (Swagger 2)."""
    node = schemas.resolve(body)
    content = node.get("content")
    if isinstance(content, Mapping) and content:
        media = next((k for k in content if "json" in str(k).lower()), next(iter(content)))
        entry = content[media]
        return entry.get("schema") if isinstance(entry, Mapping) else None
    return node.get("schema")


def _channel_fields(schemas: JsonSchemas, definition: object) -> tuple[SchemaField, ...]:
    """Payload fields of the messages of a channel: AsyncAPI 2 (``publish`` / ``subscribe``) or 3 (``messages``)."""
    channel = schemas.resolve(definition)
    messages: list[object] = []
    for key in ("subscribe", "publish"):
        operation = schemas.resolve(channel.get(key))
        if operation.get("message") is not None:
            messages.append(operation["message"])
    declared = channel.get("messages")
    if isinstance(declared, Mapping):
        messages.extend(declared.values())
    return unique_fields(f for message in messages for f in message_fields(schemas, message))


def _items(value: object) -> list[object]:
    return value if isinstance(value, list) else []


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
