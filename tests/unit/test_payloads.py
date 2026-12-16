"""Fields of API and message payloads: JSON Schema, Avro, OpenAPI / Swagger endpoints and AsyncAPI channels."""

from __future__ import annotations

import json
from typing import Any

import pytest
import yaml

from lineage_scanner.analysis.payloads import JsonSchemas, avro_fields, message_fields
from lineage_scanner.domain.models import ExtractionResult, SchemaField
from tests.conftest import ExtractFile


def _fields(result: ExtractionResult) -> dict[str, list[tuple[str, str, bool | None]]]:
    return {s.dataset.id: [(f.name, f.data_type, f.nullable) for f in s.fields] for s in result.schemas}


@pytest.mark.parametrize(
    ("schema", "expected"),
    [  # as Entitix's OpenAPI harvest types them
        ({"type": "string"}, "string"),
        ({"type": "string", "maxLength": 12}, "varchar(12)"),
        ({"type": "string", "format": "date"}, "date"),
        ({"type": "string", "format": "date-time"}, "timestamp"),
        ({"type": "string", "format": "uuid"}, "uuid"),
        ({"type": "integer"}, "integer"),
        ({"type": "integer", "format": "int64"}, "bigint"),
        ({"type": "integer", "format": "int32"}, "integer"),
        ({"type": "number", "format": "double"}, "decimal"),
        ({"type": "boolean"}, "boolean"),
        ({"type": "array", "items": {"type": "string"}}, "array"),
        ({"type": "object"}, "object"),
        ({"type": ["string", "null"]}, "string"),
        ({"$ref": "#/components/schemas/Money"}, "Money"),
        ({"allOf": [{"$ref": "#/definitions/Money"}], "description": "Notional"}, "Money"),
        ({}, ""),
    ],
)
def test_json_schema_types(schema: dict[str, Any], expected: str) -> None:
    assert JsonSchemas({}).type_of(schema) == expected


def test_json_schema_fields_follow_references_compositions_and_arrays() -> None:
    document = {
        "components": {
            "schemas": {
                "Base": {"type": "object", "required": ["id"], "properties": {"id": {"type": "integer"}}},
                "Trade": {
                    "allOf": [
                        {"$ref": "#/components/schemas/Base"},
                        {"type": "object", "required": ["px"], "properties": {
                            "px": {"type": "number", "nullable": True, "description": "Price"},
                            "venue": {"$ref": "#/components/schemas/Venue"},
                            "note": {"type": ["string", "null"]},
                        }},
                    ]
                },
                "Venue": {"type": "string", "description": "Exchange MIC"},
                "Event": {"oneOf": [{"$ref": "#/components/schemas/Trade"},
                                    {"type": "object", "properties": {"cancel_id": {"type": "string"}}}]},
                "Loop": {"$ref": "#/components/schemas/Loop"},
            }
        }
    }  # fmt: skip
    schemas = JsonSchemas(document)
    trades = schemas.fields({"type": "array", "items": {"$ref": "#/components/schemas/Trade"}})
    assert trades == (
        SchemaField("id", "integer", False),
        SchemaField("px", "decimal", True, description="Price"),
        SchemaField("venue", "Venue", True, description="Exchange MIC"),
        SchemaField("note", "string", True),
    )
    assert [f.name for f in schemas.fields({"$ref": "#/components/schemas/Event"})] == [
        "id", "px", "venue", "note", "cancel_id",
    ]  # fmt: skip
    assert schemas.fields({"$ref": "#/components/schemas/Loop"}) == ()
    assert schemas.fields({"$ref": "other.yaml#/Trade"}) == (), "other documents are not followed"
    assert schemas.fields("not a schema") == ()


def test_avro_records_are_typed_as_entitix_harvests_them() -> None:
    record = {
        "type": "record",
        "name": "Fill",
        "fields": [
            {"name": "fill_id", "type": {"type": "string", "logicalType": "uuid"}, "doc": "Fill"},
            {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "px", "type": {"type": "bytes", "logicalType": "decimal", "precision": 18, "scale": 6}},
            {"name": "venue", "type": ["null", "string"]},
            {"name": "leg", "type": {"type": "record", "name": "Leg", "fields": []}},
            {"name": "tags", "type": {"type": "array", "items": "string"}},
            {"name": "either", "type": ["int", "string"]},
        ],
    }
    assert avro_fields([record]) == (
        SchemaField("fill_id", "uuid", False, description="Fill"),
        SchemaField("ts", "timestamp", False),
        SchemaField("px", "decimal(18,6)", False),
        SchemaField("venue", "string", True),
        SchemaField("leg", "Leg", False),
        SchemaField("tags", "array", False),
        SchemaField("either", "union", False),
    )
    assert avro_fields({"type": "enum", "symbols": ["A"]}) == ()


def test_messages_of_one_of_alternatives_are_united() -> None:
    document = {"components": {"messages": {
        "Fill": {"payload": {"type": "object", "properties": {"qty": {"type": "integer"}}}},
        "Cancel": {"payload": {"type": "object", "properties": {"reason": {"type": "string"}}}},
    }}}  # fmt: skip
    message = {"oneOf": [{"$ref": "#/components/messages/Fill"}, {"$ref": "#/components/messages/Cancel"}]}
    assert [f.name for f in message_fields(JsonSchemas(document), message)] == ["qty", "reason"]


def test_openapi_endpoints_have_the_fields_of_their_payloads(extract_file: ExtractFile) -> None:
    spec = {
        "openapi": "3.1.0",
        "servers": [{"url": "https://svc.io/v1"}],
        "paths": {
            "/orders/{id}": {
                "get": {"responses": {
                    "200": {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/Order"}}}},
                    "404": {"content": {"application/json": {"schema": {"$ref": "#/components/schemas/Error"}}}},
                }},
                "patch": {
                    "requestBody": {"$ref": "#/components/requestBodies/Patch"},
                    "responses": {"204": {"description": "done"}},
                },
            },
            "/health": {"get": {"responses": {"200": {"description": "ok"}}}},
        },
        "components": {
            "schemas": {
                "Order": {"type": "object", "required": ["id"],
                          "properties": {"id": {"type": "string", "format": "uuid"}, "qty": {"type": "integer"}}},
                "Error": {"type": "object", "properties": {"message": {"type": "string"}}},
            },
            "requestBodies": {"Patch": {"content": {"text/plain": {"schema": {"type": "string"}},
                                                    "application/merge-patch+json": {"schema": {
                                                        "type": "object", "properties": {"limit": {
                                                            "type": "number"}}}}}}},
        },
    }  # fmt: skip
    result = extract_file("api/orders.yaml", yaml.safe_dump(spec))
    assert _fields(result) == {
        "https://svc.io/v1/orders/{id}": [("id", "uuid", False), ("qty", "integer", True), ("limit", "decimal", True)]
    }, "error responses and endpoints without payloads give no fields"
    (schema,) = result.schemas
    assert (schema.source, schema.detector) == ("api/orders.yaml", "openapi.schema")


def test_swagger_body_parameters_and_response_schemas(extract_file: ExtractFile) -> None:
    spec = {
        "swagger": "2.0",
        "host": "legacy.io",
        "basePath": "/api",
        "schemes": ["https"],
        "parameters": {"Body": {"in": "body", "name": "b", "schema": {"$ref": "#/definitions/Fill"}}},
        "paths": {
            "/fills": {
                "post": {"parameters": [{"$ref": "#/parameters/Body"}, {"in": "query", "name": "dry"}],
                         "responses": {"201": {"schema": {"type": "object", "properties": {"id": {"type": "integer",
                                                                                                  "format": "int64"}}}}}},
            }
        },
        "definitions": {"Fill": {"type": "object", "required": ["qty"], "properties": {
            "qty": {"type": "integer"}, "ts": {"type": "string", "format": "date-time"}}}},
    }  # fmt: skip
    result = extract_file("api/swagger.json", json.dumps(spec))
    assert _fields(result) == {
        "https://legacy.io/api/fills": [("qty", "integer", False), ("ts", "timestamp", True), ("id", "bigint", True)]
    }


def test_asyncapi_channels_have_the_fields_of_their_messages(extract_file: ExtractFile) -> None:
    v2 = (
        "asyncapi: 2.6.0\nservers:\n  prod:\n    url: broker:9092\n    protocol: kafka\nchannels:\n"
        "  trades.executed:\n    subscribe:\n      message:\n        $ref: '#/components/messages/Trade'\n"
        "  quotes:\n    publish:\n      message:\n        schemaFormat: application/vnd.apache.avro;version=1.9.0\n"
        "        payload:\n          type: record\n          name: Quote\n          fields:\n"
        "            - {name: bid, type: double}\n            - {name: venue, type: ['null', string]}\n"
        "components:\n  messages:\n    Trade:\n      payload:\n        type: object\n        required: [id]\n"
        "        properties:\n          id: {type: string}\n          qty: {type: integer, format: int64}\n"
    )
    assert _fields(extract_file("api/events.yaml", v2)) == {
        "kafka://broker:9092/trades.executed": [("id", "string", False), ("qty", "bigint", True)],
        "kafka://broker:9092/quotes": [("bid", "double", False), ("venue", "string", True)],
    }
    v3 = (
        "asyncapi: 3.0.0\nservers:\n  prod:\n    host: broker:9092\n    protocol: kafka\nchannels:\n"
        "  fills:\n    address: oms.fills\n    messages:\n      Fill:\n        payload:\n"
        "          schemaFormat: application/vnd.apache.avro+json;version=1.9.0\n          schema:\n"
        "            type: record\n            name: Fill\n            fields: [{name: fill_id, type: long}]\n"
        "      Cancel:\n        $ref: '#/components/messages/Cancel'\n"
        "components:\n  messages:\n    Cancel:\n      payload:\n        type: object\n"
        "        properties:\n          fill_id: {type: integer, description: Cancelled fill}\n"
        "          reason: {type: string}\n"
    )
    result = extract_file("api/events3.yaml", v3)
    assert _fields(result) == {
        "kafka://broker:9092/oms.fills": [("fill_id", "long", False), ("reason", "string", True)]
    }
    (schema,) = result.schemas
    assert schema.detector == "asyncapi.payload"
    assert schema.fields[0].description == "Cancelled fill", "another message completes what one leaves unsaid"
