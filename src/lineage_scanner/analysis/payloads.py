"""Fields of API and message payloads: JSON Schema (OpenAPI, Swagger, AsyncAPI) and Avro records.

The fields of a payload are its top-level properties - of the items, for an array of objects - with
``allOf`` parts merged and ``oneOf`` / ``anyOf`` alternatives united; local ``$ref`` pointers are followed.
Types are written as Entitix's harvest of OpenAPI and Avro documents writes them (``timestamp`` for a
``date-time`` string, ``bigint`` for an ``int64`` integer, ``varchar(n)`` for a string of ``maxLength`` n, the
schema's name for a ``$ref``), so an endpoint found in code and the same endpoint harvested in Entitix describe
their attributes alike. A field is nullable unless it is required and not declared ``nullable`` / ``null``.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Any, Final

from lineage_scanner.domain.models import SchemaField, unique_fields

_JSON_TYPES: Final[dict[tuple[str, str | None], str]] = {
    ("string", "date"): "date",
    ("string", "date-time"): "timestamp",
    ("integer", "int64"): "bigint",
    ("integer", None): "integer",
    ("number", None): "decimal",
    ("boolean", None): "boolean",
    ("array", None): "array",
    ("object", None): "object",
}
_AVRO_LOGICAL: Final = {
    "timestamp-millis": "timestamp",
    "timestamp-micros": "timestamp",
    "date": "date",
    "uuid": "uuid",
}
_MAX_DEPTH: Final = 16
"""References and nested compositions followed at most (cyclic schemas end there)."""

type Node = Mapping[str, Any]


class JsonSchemas:
    """The JSON Schema objects of one document, read through its local ``$ref`` pointers."""

    def __init__(self, document: Node) -> None:
        self._document = document

    def resolve(self, node: object) -> Node:
        """``node`` with its ``$ref`` (and theirs) followed; ``{}`` for anything that is not an object."""
        for _ in range(_MAX_DEPTH):
            if not isinstance(node, Mapping) or not isinstance(node.get("$ref"), str):
                break
            node = self._pointer(node["$ref"])
        return node if isinstance(node, Mapping) and "$ref" not in node else {}

    def fields(self, schema: object) -> tuple[SchemaField, ...]:
        """The top-level fields of a payload schema."""
        properties, required = self._properties(schema, 0)
        return tuple(
            SchemaField(
                name,
                self.type_of(value),
                _nullable(name, self.resolve(value) or value, required),
                description=self._description(value),
            )
            for name, value in properties.items()
            if isinstance(name, str) and name
        )

    def _description(self, value: object) -> str:
        own = _text(value.get("description")) if isinstance(value, Mapping) else ""
        return own or _text(self.resolve(value).get("description"))

    def type_of(self, value: object) -> str:
        """The type of a property, as Entitix's OpenAPI harvest writes it."""
        reference = _reference(value)
        if reference:
            return reference
        node = value if isinstance(value, Mapping) else {}
        kinds = node.get("type")
        kind = next((k for k in kinds if k != "null"), None) if isinstance(kinds, list) else kinds
        if kind is None:
            parts = [_reference(part) for key in ("allOf", "oneOf", "anyOf") for part in _list(node.get(key))]
            return next((p for p in parts if p), "")
        form = node.get("format")
        if kind == "string" and node.get("maxLength"):
            return f"varchar({node['maxLength']})"
        if kind == "string" and not form:
            return "string"
        return _JSON_TYPES.get((str(kind), str(form))) or _JSON_TYPES.get((str(kind), None)) or str(form or kind)

    def _properties(self, schema: object, depth: int) -> tuple[dict[str, Any], set[str]]:
        node = self.resolve(schema)
        if depth > _MAX_DEPTH or not node:
            return {}, set()
        if "properties" not in node and (node.get("type") == "array" or "items" in node):
            return self._properties(node.get("items"), depth + 1)
        properties: dict[str, Any] = {}
        required = {str(name) for name in _list(node.get("required"))}
        for part in _list(node.get("allOf")):
            found, needed = self._properties(part, depth + 1)
            properties.update(found)
            required |= needed
        own = node.get("properties")
        if isinstance(own, Mapping):
            properties.update(own)
        for key in ("oneOf", "anyOf"):  # alternatives: one of them is sent, so none of their fields is required
            for part in _list(node.get(key)):
                for name, value in self._properties(part, depth + 1)[0].items():
                    properties.setdefault(name, value)
        return properties, required

    def _pointer(self, reference: str) -> object:
        if not reference.startswith("#/"):
            return None  # another document: not followed
        node: object = self._document
        for part in reference[2:].split("/"):
            if not isinstance(node, Mapping):
                return None
            node = node.get(part.replace("~1", "/").replace("~0", "~"))
        return node


def avro_fields(schema: object) -> tuple[SchemaField, ...]:
    """The fields of an Avro record (the first record of a union of records)."""
    record = next((r for r in _records(schema)), None)
    if record is None:
        return ()
    found = []
    for field in _list(record.get("fields")):
        if isinstance(field, Mapping) and _text(field.get("name")):
            data_type, nullable = _avro_type(field.get("type"))
            found.append(
                SchemaField(_text(field.get("name")), data_type, nullable, description=_text(field.get("doc")))
            )
    return tuple(found)


def message_fields(schemas: JsonSchemas, message: object) -> tuple[SchemaField, ...]:
    """The payload fields of an AsyncAPI message (2.x or 3.x; JSON Schema or Avro; ``oneOf`` messages united)."""
    node = schemas.resolve(message)
    alternatives = _list(node.get("oneOf"))
    if alternatives:
        return unique_fields(f for part in alternatives for f in message_fields(schemas, part))
    payload, form = node.get("payload"), _text(node.get("schemaFormat"))
    resolved = schemas.resolve(payload)
    if "schemaFormat" in resolved and "schema" in resolved:  # AsyncAPI 3 multi-format schema object
        payload, form = resolved["schema"], _text(resolved["schemaFormat"])
    if "avro" in form.lower():
        return avro_fields(schemas.resolve(payload) or payload)
    return schemas.fields(payload)


def _records(schema: object) -> Iterator[Node]:
    if isinstance(schema, list):
        for item in schema:
            yield from _records(item)
    elif isinstance(schema, Mapping) and schema.get("type") == "record":
        yield schema


def _avro_type(kind: object) -> tuple[str, bool]:
    """The data type of an Avro field type, and whether it is nullable (a union with ``null``)."""
    if isinstance(kind, list):
        rest = [k for k in kind if k != "null"]
        data_type, _ = _avro_type(rest[0]) if len(rest) == 1 else ("union", False)
        return data_type, "null" in kind
    if isinstance(kind, Mapping):
        logical = _text(kind.get("logicalType"))
        if logical == "decimal":
            return f"decimal({kind.get('precision', '')},{kind.get('scale', 0)})", False
        if logical:
            return _AVRO_LOGICAL.get(logical, logical), False
        inner = kind.get("type")
        return (_text(kind.get("name")) or "record") if inner == "record" else _text(inner), False
    return _text(kind), False


def _nullable(name: str, value: object, required: set[str]) -> bool:
    node = value if isinstance(value, Mapping) else {}
    kinds = node.get("type")
    return node.get("nullable") is True or (isinstance(kinds, list) and "null" in kinds) or name not in required


def _reference(value: object) -> str:
    if isinstance(value, Mapping) and isinstance(value.get("$ref"), str):
        return str(value["$ref"]).rstrip("/").rsplit("/", 1)[-1]
    return ""


def _list(value: object) -> list[Any]:
    return value if isinstance(value, list) else []


def _text(value: object) -> str:
    return str(value).strip() if isinstance(value, str | int | float) and not isinstance(value, bool) else ""
