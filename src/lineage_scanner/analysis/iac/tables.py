"""Tables and views declared as infrastructure: where each format keeps names, columns and view SQL.

One model, two consumers: schema providers turn a :class:`TableDefinition` into catalog entries (columns, or a
view definition resolved after the scan's other schemas), extractors turn it into lineage (the view's query
writes the view; external locations feed the table). Supported declarations:

* Glue Data Catalog tables (CloudFormation ``AWS::Glue::Table``, Terraform ``aws_glue_catalog_table``,
  Crossplane ``CatalogTable``) - storage and partition columns, the S3 location, and Athena views, whose SQL
  and columns sit base64-encoded in ``ViewOriginalText`` (``/* Presto View: ... */``);
* S3 Tables (``AWS::S3Tables::Table``, ``aws_s3tables_table``) - the Iceberg schema;
* BigQuery tables (Terraform ``google_bigquery_table``, Config Connector ``BigQueryTable``, Crossplane
  ``Table``) - the JSON schema, view / materialized-view SQL (legacy ``[project:dataset.table]`` references
  rewritten) and external data source URIs;
* Snowflake (``snowflake_table``, ``snowflake_view``, ``snowflake_materialized_view``,
  ``snowflake_dynamic_table``) and Databricks Unity Catalog (``databricks_sql_table``) in Terraform.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Final

from lineage_scanner.analysis.iac.cloudformation import CloudFormationTemplate
from lineage_scanner.analysis.iac.documents import lookup, mappings, text
from lineage_scanner.analysis.iac.terraform import Node, Resource, Unknown, Value, render
from lineage_scanner.domain.cloud import name_parts
from lineage_scanner.domain.models import SchemaField

_PRESTO_VIEW: Final = re.compile(r"/\*\s*Presto View:\s*(?P<payload>[A-Za-z0-9+/=\s]+?)\s*\*/", re.IGNORECASE)
_SQL_START: Final = re.compile(r"^\s*(?:\(\s*)*(?:select|with|from)\b", re.IGNORECASE)
_LEGACY_TABLE: Final = re.compile(r"\[(?P<project>[\w\-.]+:)?(?P<table>[\w\-]+\.[\w\-$*]+)\]")
_EXTERNAL_NAME: Final = "crossplane.io/external-name"


@dataclass(frozen=True, slots=True)
class TableDefinition:
    """A table or view declared by infrastructure as code.

    ``name`` is the table as SQL of ``system`` refers to it (``db.table``, ``dataset.table``,
    ``database.schema.table``). ``query_line`` is where the view's SQL starts in the declaring file, ``0`` when
    it does not start there (read with ``file()``, built by a function); lines inside the SQL then do not map
    onto the file.
    """

    system: str
    name: str
    columns: tuple[str, ...] = ()
    query: str = ""
    dialect: str | None = None
    locations: tuple[str, ...] = ()
    unit: str = ""
    line: int = 0
    query_line: int = 0
    fields: tuple[SchemaField, ...] = ()
    """Types, nullability and comments of the columns; when given alone, they name the columns too."""

    def __post_init__(self) -> None:
        if self.fields and not self.columns:
            object.__setattr__(self, "columns", tuple(f.name for f in self.fields))

    @property
    def catalog_name(self) -> str:
        """The name with unresolved qualifiers (``{var.dataset}.trades``) cut off: ``trades``."""
        parts = name_parts(self.name)
        known = [i for i, part in enumerate(parts) if "{" in part]
        if known and known[-1] == len(parts) - 1:
            return ""
        return ".".join(parts[known[-1] + 1 :] if known else parts)


# ------------------------------------------------------------------ shared formats


def glue_view(original: str, expanded: str = "") -> tuple[str, tuple[SchemaField, ...]]:
    """SQL and columns of a Glue view: an Athena (Presto) view or a Hive / Spark view text."""
    match = _PRESTO_VIEW.search(original)
    if match:
        try:
            data = json.loads(base64.b64decode("".join(match.group("payload").split()), validate=False))
        except (binascii.Error, ValueError, UnicodeDecodeError):
            data = None
        if isinstance(data, Mapping):
            return text(data.get("originalSql")), tuple(_mapped_fields(data.get("columns")))
    for candidate in (expanded, original):
        if _SQL_START.match(candidate):
            return candidate, ()
    return "", ()


def bigquery_fields(schema: object) -> tuple[SchemaField, ...]:
    """Top-level columns of a BigQuery JSON schema (a list of fields, or ``{"fields": [...]}``).

    ``mode`` gives nullability (``REQUIRED``); a ``REPEATED`` field is an ``ARRAY<type>``.
    """
    if isinstance(schema, str):
        try:
            schema = json.loads(schema)
        except ValueError:
            return ()
    if isinstance(schema, Mapping):
        schema = schema.get("fields")
    found = []
    for field in mappings(schema):
        name, kind, mode = text(field.get("name")), text(field.get("type")), text(field.get("mode")).upper()
        if name:
            data_type = f"ARRAY<{kind}>" if mode == "REPEATED" and kind else kind
            found.append(SchemaField(name, data_type, mode != "REQUIRED", description=text(field.get("description"))))
    return tuple(found)


def bigquery_sql(query: str, *, legacy: bool) -> str:
    """Legacy SQL table references (``[project:dataset.table]``) as standard SQL ones."""
    if not legacy:
        return query

    def standard(match: re.Match[str]) -> str:
        project = (match.group("project") or "").rstrip(":")
        return f"`{project + '.' if project else ''}{match.group('table')}`"

    return _LEGACY_TABLE.sub(standard, query)


def _mapped_fields(
    columns: object, name: str = "name", kind: str = "type", comment: str = "comment", required: str = ""
) -> list[SchemaField]:
    """Columns written as mappings (``{Name: id, Type: bigint, Comment: ...}``)."""
    found = []
    for column in mappings(columns):
        if text(column.get(name)):
            flag = column.get(required) if required else None
            nullable = None if not isinstance(flag, bool) else not flag
            found.append(SchemaField(text(column.get(name)), text(column.get(kind)), nullable,
                                     description=text(column.get(comment))))  # fmt: skip
    return found


def _block_fields(blocks: list[Node], *, required: str = "") -> list[SchemaField]:
    """Columns written as Terraform blocks (``column { name = "id" type = "NUMBER" nullable = false }``)."""
    found = []
    for block in blocks:
        if block.text("name"):
            flag = block.value(required) if required else block.value("nullable")
            nullable = None if not isinstance(flag, bool) else (not flag if required else flag)
            found.append(SchemaField(block.text("name"), block.text("type"), nullable,
                                     description=block.text("comment")))  # fmt: skip
    return found


def _complete(*parts: str) -> str:
    """A dotted name - ``""`` when a part is missing."""
    return ".".join(parts) if all(parts) else ""


# ------------------------------------------------------------------ CloudFormation


def cloudformation_table(template: CloudFormationTemplate, lid: str) -> TableDefinition | None:
    kind, properties = template.kind(lid), template.properties(lid)
    if kind == "AWS::Glue::Table":
        table = properties.get("TableInput")
        if not isinstance(table, Mapping) or not template.value(table.get("Name")):
            return None
        storage = table.get("StorageDescriptor")
        storage = storage if isinstance(storage, Mapping) else {}
        query, view_columns = glue_view(template.value(table.get("ViewOriginalText")),
                                        template.value(table.get("ViewExpandedText")))  # fmt: skip
        columns = [*_mapped_fields(storage.get("Columns"), "Name", "Type", "Comment"),
                   *_mapped_fields(table.get("PartitionKeys"), "Name", "Type", "Comment")]  # fmt: skip
        location = template.value(storage.get("Location"))
        return TableDefinition(
            "glue", template.name(lid), query=query, dialect="athena", locations=(location,) if location else (),
            unit=lid, fields=tuple(columns) or view_columns,
        )  # fmt: skip
    if kind == "AWS::S3Tables::Table":
        name = _complete(template.value(properties.get("Namespace")), template.value(properties.get("TableName")))
        fields = lookup(properties, "IcebergMetadata.IcebergSchema.SchemaFieldList")
        columns = _mapped_fields(fields, "Name", "Type", required="Required")
        return TableDefinition("s3tables", name, unit=lid, fields=tuple(columns)) if name else None
    return None


def cloudformation_tables(template: CloudFormationTemplate) -> Iterator[TableDefinition]:
    for lid in template.resources:
        table = cloudformation_table(template, lid)
        if table is not None:
            yield table


# ------------------------------------------------------------------ Kubernetes


def kubernetes_table(document: Mapping[str, Any]) -> TableDefinition | None:
    """Config Connector ``BigQueryTable``, Crossplane BigQuery ``Table`` and Glue ``CatalogTable``."""
    api, kind = text(document.get("apiVersion")), text(document.get("kind"))
    group = api.split("/", 1)[0]
    metadata = document.get("metadata")
    if not isinstance(metadata, Mapping):
        return None
    unit = f"{kind}/{text(metadata.get('name'))}"
    if group == "bigquery.cnrm.cloud.google.com" and kind == "BigQueryTable":
        spec = lookup(document, "spec", {})
        table = text(spec.get("resourceID")) or text(metadata.get("name"))
        return _bigquery(_reference(spec.get("datasetRef")), table, spec, unit)
    annotations = metadata.get("annotations")
    external = text(annotations.get(_EXTERNAL_NAME)) if isinstance(annotations, Mapping) else ""
    name = external or text(metadata.get("name"))
    provider = lookup(document, "spec.forProvider", {})
    if re.fullmatch(r"bigquery\.gcp\.(?:m\.)?upbound\.io", group) and kind == "Table":
        dataset = text(provider.get("datasetId")) or text(lookup(provider, "datasetIdRef.name"))
        return _bigquery(dataset, name, _first_blocks(provider), unit)
    if re.fullmatch(r"glue\.aws\.(?:m\.)?upbound\.io", group) and kind == "CatalogTable":
        database = text(provider.get("databaseName")) or text(lookup(provider, "databaseNameRef.name"))
        storage = next(mappings(provider.get("storageDescriptor")), {})
        columns = [*_mapped_fields(storage.get("columns")), *_mapped_fields(provider.get("partitionKeys"))]
        query, view_columns = glue_view(text(provider.get("viewOriginalText")),
                                        text(provider.get("viewExpandedText")))  # fmt: skip
        location = text(storage.get("location"))
        return TableDefinition(
            "glue", _complete(database, name), query=query, dialect="athena",
            locations=(location,) if location else (), unit=unit, fields=tuple(columns) or view_columns,
        )  # fmt: skip
    return None


def _first_blocks(spec: Mapping[str, Any]) -> dict[str, Any]:
    """Crossplane renders Terraform blocks as one-element lists: ``view: [{query: ...}]``."""
    return {key: next(mappings(value), value) if isinstance(value, list) else value for key, value in spec.items()}


def _reference(ref: object) -> str:
    """``datasetRef``: ``external: projects/p/datasets/d`` (or ``d``), else the referenced object's name."""
    if not isinstance(ref, Mapping):
        return ""
    external = text(ref.get("external"))
    return external.rstrip("/").rsplit("/", 1)[-1] if external else text(ref.get("name"))


def _bigquery(dataset: str, table: str, spec: Mapping[str, Any], unit: str) -> TableDefinition | None:
    name = _complete(dataset, table)
    if not name:
        return None
    external = spec.get("externalDataConfiguration")
    external = external if isinstance(external, Mapping) else {}
    columns = bigquery_fields(spec.get("schema")) or bigquery_fields(external.get("schema"))
    query = ""
    for key in ("view", "materializedView"):
        view = spec.get(key)
        if isinstance(view, Mapping) and text(view.get("query")):
            legacy = view.get("useLegacySql") is True
            query = bigquery_sql(text(view.get("query")), legacy=legacy)
            break
    uris = external.get("sourceUris")
    locations = tuple(text(u) for u in uris if text(u)) if isinstance(uris, list) else ()
    return TableDefinition("bigquery", name, query=query, dialect="bigquery", locations=locations, unit=unit,
                           fields=columns)  # fmt: skip


# ------------------------------------------------------------------ Terraform


def terraform_table(resource: Resource) -> TableDefinition | None:
    if resource.mode != "resource":
        return None
    reader = _TERRAFORM_TABLES.get(resource.type)
    return reader(resource) if reader is not None else None


def _definition(resource: Resource, system: str, name: str, **fields: Any) -> TableDefinition | None:
    if not name:
        return None
    return TableDefinition(system, name, unit=resource.address, line=resource.line, **fields)


def _query(node: Node, attribute: str) -> tuple[str, int]:
    query = node.text(attribute)
    line, inline = node.source_line(attribute)
    return query, line if inline and query else 0


def _strings(value: Value) -> tuple[str, ...]:
    items = value if isinstance(value, list) else [value] if value else []
    return tuple(render(item) for item in items if item and not isinstance(item, Unknown))


def _tf_glue(resource: Resource) -> TableDefinition | None:
    node = resource.node
    name = _complete(node.text("database_name"), node.text("name"))
    storage = node.block("storage_descriptor")
    columns = _block_fields(storage.blocks("columns")) if storage else []
    columns += _block_fields(node.blocks("partition_keys"))
    query, view_columns = glue_view(node.text("view_original_text"), node.text("view_expanded_text"))
    location = storage.text("location") if storage else ""
    plain_text = [a for a in ("view_expanded_text", "view_original_text") if query and node.text(a) == query]
    line = _query(node, plain_text[0])[1] if plain_text else 0  # Athena views are base64: no line mapping
    return _definition(
        resource, "glue", name, fields=tuple(columns) or view_columns, query=query,
        dialect="athena", locations=(location,) if location else (), query_line=line,
    )  # fmt: skip


def _tf_bigquery(resource: Resource) -> TableDefinition | None:
    node = resource.node
    name = _complete(node.text("dataset_id"), node.text("table_id"))
    external = node.block("external_data_configuration")
    columns = bigquery_fields(node.value("schema"))
    if not columns and external is not None:
        columns = bigquery_fields(external.value("schema"))
    query, line = "", 0
    for kind in ("view", "materialized_view"):
        view = node.block(kind)
        if view is not None and view.attribute("query") is not None:
            query, line = _query(view, "query")
            query = bigquery_sql(query, legacy=kind == "view" and view.value("use_legacy_sql") is not False)
            break
    locations = _strings(external.value("source_uris")) if external is not None else ()
    return _definition(resource, "bigquery", name, fields=columns, query=query, dialect="bigquery",
                       locations=locations, query_line=line)  # fmt: skip


def _tf_columns(node: Node) -> tuple[SchemaField, ...]:
    return tuple(_block_fields(node.blocks("column")))


def _tf_snowflake(attribute: str | None) -> Callable[[Resource], TableDefinition | None]:
    def read(resource: Resource) -> TableDefinition | None:
        node = resource.node
        name = _complete(node.text("database"), node.text("schema"), node.text("name"))
        query, line = _query(node, attribute) if attribute else ("", 0)
        return _definition(resource, "snowflake", name, fields=_tf_columns(node), query=query, dialect="snowflake",
                           query_line=line)  # fmt: skip

    return read


def _tf_databricks(resource: Resource) -> TableDefinition | None:
    node = resource.node
    name = _complete(node.text("catalog_name"), node.text("schema_name"), node.text("name"))
    query, line = _query(node, "view_definition")
    location = node.text("storage_location")
    return _definition(resource, "databricks", name, fields=_tf_columns(node), query=query, dialect="databricks",
                       locations=(location,) if location else (), query_line=line)  # fmt: skip


def _tf_s3tables(resource: Resource) -> TableDefinition | None:
    node = resource.node
    schema = node.block("metadata")
    iceberg = schema.block("iceberg") if schema else None
    fields = iceberg.block("schema") if iceberg else None
    columns = tuple(_block_fields(fields.blocks("field"), required="required")) if fields else ()
    return _definition(resource, "s3tables", _complete(node.text("namespace"), node.text("name")), fields=columns)


_TERRAFORM_TABLES: Final[dict[str, Callable[[Resource], TableDefinition | None]]] = {
    "aws_glue_catalog_table": _tf_glue,
    "google_bigquery_table": _tf_bigquery,
    "snowflake_table": _tf_snowflake(None),
    "snowflake_view": _tf_snowflake("statement"),
    "snowflake_materialized_view": _tf_snowflake("statement"),
    "snowflake_dynamic_table": _tf_snowflake("query"),
    "databricks_sql_table": _tf_databricks,
    "aws_s3tables_table": _tf_s3tables,
}
TERRAFORM_TABLE_TYPES: Final = frozenset(_TERRAFORM_TABLES)
