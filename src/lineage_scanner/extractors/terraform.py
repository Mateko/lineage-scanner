"""Terraform / HCL: data stores declared as infrastructure, and the data their resources move.

Files are parsed with the HCL parser and evaluated against their module (see
:mod:`lineage_scanner.analysis.iac.terraform`): variables, locals and references to the module's other
resources resolve, ``for_each`` / ``count`` instances are expanded, ``file()`` / ``templatefile()`` are read.
Every managed data store becomes a reference. Resources that carry SQL or move data add lineage:

* tables and views (Glue, BigQuery, Snowflake, Databricks): the view's query writes the view, external
  locations (Glue / Databricks storage, BigQuery external data) feed the table;
* BigQuery jobs (query / load / extract / copy) and scheduled queries (data transfer configs);
* Athena named queries, Snowflake tasks and pipes, Redshift Data statements.

A child module - a directory other modules call with a local ``source`` - is evaluated once per call
instance, with the call's arguments: ``module.lake.aws_s3_bucket.raw`` of ``envs/prod`` and of ``envs/dev``
name the buckets each deploys. Findings of one resource instance share a unit (its root module and address),
so co-occurrence inference never pairs two resources.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final

from lineage_scanner.analysis.iac.hcl import Call, parse
from lineage_scanner.analysis.iac.tables import TERRAFORM_TABLE_TYPES, TableDefinition, terraform_table
from lineage_scanner.analysis.iac.terraform import (
    Evaluator,
    Node,
    Resource,
    TerraformIndex,
    TerraformSymbols,
    directory_of,
    resources,
)
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.cloud import cloud_dataset, engine_system
from lineage_scanner.domain.models import AccessMode, Dataset, DatasetKind, ExtractionResult
from lineage_scanner.extractors.base import Extractor
from lineage_scanner.extractors.manifests import dms, stepfunctions
from lineage_scanner.extractors.manifests.base import Findings

_PLACEHOLDER: Final = re.compile(r"\{([^{}]+)\}")


@dataclass(frozen=True, slots=True)
class _Mapping:
    kind: DatasetKind
    system: str
    template: str  # attribute names in braces, alternatives separated by `|`; ``_name`` = resource label


K = DatasetKind
_RESOURCES: Final[dict[str, _Mapping]] = {
    "aws_s3_bucket": _Mapping(K.OBJECT_STORE, "s3", "{bucket|_name}"),
    "aws_db_instance": _Mapping(K.DATABASE, "{engine}", "{identifier|db_name|_name}"),
    "aws_rds_cluster": _Mapping(K.DATABASE, "{engine}", "{cluster_identifier|database_name|_name}"),
    "aws_redshift_cluster": _Mapping(K.DATABASE, "redshift", "{cluster_identifier|database_name|_name}"),
    "aws_dynamodb_table": _Mapping(K.TABLE, "dynamodb", "{name|_name}"),
    "aws_kinesis_stream": _Mapping(K.STREAM, "kinesis", "{name|_name}"),
    "aws_kinesis_firehose_delivery_stream": _Mapping(K.STREAM, "firehose", "{name|_name}"),
    "aws_msk_cluster": _Mapping(K.STREAM, "kafka", "{cluster_name|_name}"),
    "aws_sqs_queue": _Mapping(K.QUEUE, "sqs", "{name|_name}"),
    "aws_sns_topic": _Mapping(K.STREAM, "sns", "{name|_name}"),
    "aws_glue_catalog_database": _Mapping(K.DATABASE, "glue", "{name|_name}"),
    "aws_glue_catalog_table": _Mapping(K.TABLE, "glue", "{database_name}.{name|_name}"),
    "aws_athena_database": _Mapping(K.DATABASE, "athena", "{name|_name}"),
    "aws_s3tables_table": _Mapping(K.TABLE, "s3tables", "{namespace}.{name|_name}"),
    "aws_elasticache_cluster": _Mapping(K.DATABASE, "redis", "{cluster_id|_name}"),
    "aws_opensearch_domain": _Mapping(K.DATABASE, "opensearch", "{domain_name|_name}"),
    "aws_elasticsearch_domain": _Mapping(K.DATABASE, "elasticsearch", "{domain_name|_name}"),
    "aws_docdb_cluster": _Mapping(K.DATABASE, "mongodb", "{cluster_identifier|_name}"),
    "aws_timestreamwrite_table": _Mapping(K.TABLE, "timestream", "{database_name}.{table_name|_name}"),
    "google_bigquery_dataset": _Mapping(K.DATABASE, "bigquery", "{dataset_id|_name}"),
    "google_bigquery_table": _Mapping(K.TABLE, "bigquery", "{dataset_id}.{table_id|_name}"),
    "google_storage_bucket": _Mapping(K.OBJECT_STORE, "gs", "{name|_name}"),
    "google_pubsub_topic": _Mapping(K.STREAM, "pubsub", "{name|_name}"),
    "google_pubsub_subscription": _Mapping(K.STREAM, "pubsub", "{topic|name|_name}"),
    "google_sql_database_instance": _Mapping(K.DATABASE, "cloudsql", "{name|_name}"),
    "google_sql_database": _Mapping(K.DATABASE, "cloudsql", "{instance}/{name|_name}"),
    "google_spanner_database": _Mapping(K.DATABASE, "spanner", "{instance}/{name|_name}"),
    "google_bigtable_instance": _Mapping(K.DATABASE, "bigtable", "{name|_name}"),
    "azurerm_storage_account": _Mapping(K.OBJECT_STORE, "azure-storage", "{name|_name}"),
    "azurerm_storage_container": _Mapping(K.OBJECT_STORE, "azure-blob", "{storage_account_name}/{name|_name}"),
    "azurerm_mssql_database": _Mapping(K.DATABASE, "sqlserver", "{name|_name}"),
    "azurerm_postgresql_flexible_server": _Mapping(K.DATABASE, "postgres", "{name|_name}"),
    "azurerm_cosmosdb_account": _Mapping(K.DATABASE, "cosmosdb", "{name|_name}"),
    "azurerm_eventhub": _Mapping(K.STREAM, "eventhub", "{name|_name}"),
    "azurerm_servicebus_queue": _Mapping(K.QUEUE, "servicebus", "{name|_name}"),
    "azurerm_servicebus_topic": _Mapping(K.STREAM, "servicebus", "{name|_name}"),
    "snowflake_database": _Mapping(K.DATABASE, "snowflake", "{name|_name}"),
    "snowflake_schema": _Mapping(K.DATABASE, "snowflake", "{database}.{name|_name}"),
    "snowflake_table": _Mapping(K.TABLE, "snowflake", "{database}.{schema}.{name|_name}"),
    "snowflake_view": _Mapping(K.TABLE, "snowflake", "{database}.{schema}.{name|_name}"),
    "snowflake_materialized_view": _Mapping(K.TABLE, "snowflake", "{database}.{schema}.{name|_name}"),
    "snowflake_dynamic_table": _Mapping(K.TABLE, "snowflake", "{database}.{schema}.{name|_name}"),
    "snowflake_stage": _Mapping(K.OBJECT_STORE, "stage", "{database}.{schema}.{name|_name}"),
    "databricks_table": _Mapping(K.TABLE, "databricks", "{catalog_name}.{schema_name}.{name|_name}"),
    "databricks_sql_table": _Mapping(K.TABLE, "databricks", "{catalog_name}.{schema_name}.{name|_name}"),
    "confluent_kafka_topic": _Mapping(K.STREAM, "kafka", "{topic_name|_name}"),
    "kafka_topic": _Mapping(K.STREAM, "kafka", "{name|_name}"),
    "mongodbatlas_cluster": _Mapping(K.DATABASE, "mongodb", "{name|_name}"),
    "postgresql_database": _Mapping(K.DATABASE, "postgres", "{name|_name}"),
    "mysql_database": _Mapping(K.DATABASE, "mysql", "{name|_name}"),
}


class TerraformExtractor(Extractor):
    name = "terraform"
    priority = 20

    def supports(self, file: SourceFile, head: str) -> bool:
        return file.language is Language.HCL

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        result = self.new_result(file)
        findings = Findings(self, file, content, result)
        body = parse(content)
        if not any(block.type in {"resource", "data"} for block in body.blocks):
            return result  # variables, outputs, module calls: what they mean is evaluated where it is used
        symbols = self._symbols(file, content)
        for module in symbols.instances(directory_of(file.relative_path)):
            for resource in resources(body, Evaluator(symbols, module), _TYPES):
                unit = f"{module.root or '.'}:{resource.address}" if module.address else resource.address
                with findings.unit(unit):
                    _Resource(resource, findings).record()
        return result.deduplicated()

    def _symbols(self, file: SourceFile, content: str) -> TerraformSymbols:
        """The repository's Terraform index, or - analysing one file - an index of the file alone."""
        if self.context.terraform is not None:
            return self.context.terraform
        return TerraformIndex.build(file.root, [(file.relative_path, content)])


class _Resource:
    """What one resource instance declares and moves."""

    def __init__(self, resource: Resource, findings: Findings) -> None:
        self.resource = resource
        self.node = resource.node
        self.findings = findings
        self.resolver = findings.context.resolver
        self.detector = f"terraform.{resource.type}"
        self.attributes: dict[str, str | None] = {"terraform_address": resource.address, "block": resource.mode}
        if resource.module.address:  # a child module: the root module whose call instantiated it
            self.attributes["terraform_root_module"] = resource.module.root or "."

    def record(self) -> None:
        mapping = _RESOURCES.get(self.resource.type)
        if mapping is not None:
            self.findings.access(
                self.store(mapping), AccessMode.REFERENCE, self.resource.line, detector="terraform.resource",
                snippet=f'{self.resource.mode} "{self.resource.type}" "{self.resource.name}"',
                attributes=self.attributes,
            )  # fmt: skip
        table = terraform_table(self.resource)
        if table is not None:
            self.table(table)
        handler = _HANDLERS.get(self.resource.type) if self.resource.mode == "resource" else None
        if handler is not None:
            handler(self)

    # ------------------------------------------------------------ naming
    def store(self, mapping: _Mapping) -> Dataset:
        system = mapping.system
        if system.startswith("{"):  # an engine attribute (RDS)
            engine = self.render(system)
            system = "database" if engine.startswith("{") else engine_system(engine)
        return cloud_dataset(system, self.render(mapping.template), mapping.kind)

    def render(self, template: str, node: Node | None = None) -> str:
        """Fill ``{attribute|alternative}`` placeholders; unresolved ones stay as ``{attribute}``."""
        node = node or self.node

        def substitute(match: re.Match[str]) -> str:
            for key in match.group(1).split("|"):
                value = self.resource.name if key == "_name" else node.text(key)
                if value:
                    return value
            return "{" + match.group(1).split("|")[0] + "}"

        return _PLACEHOLDER.sub(substitute, template)

    def table_ref(self, node: Node | None) -> str:
        """A BigQuery ``{project_id, dataset_id, table_id}`` block as ``dataset.table``."""
        if node is None:
            return ""
        dataset, table = node.text("dataset_id"), node.text("table_id")
        return f"{dataset}.{table}" if dataset and table else ""

    # ----------------------------------------------------------- lineage
    def table(self, table: TableDefinition) -> None:
        target = cloud_dataset(table.system, table.name, K.TABLE)
        for location in table.locations:
            source = self.resolver.from_uri(location)
            if source is not None:
                self.findings.transfer(source, target, table.line, detector=self.detector, snippet=location,
                                       attributes=self.attributes)  # fmt: skip
        if table.query:
            self.findings.derive(
                table.name, table.query, table.query_line or table.line, detector=self.detector,
                system=table.system, dialect=table.dialect, relative=bool(table.query_line),
            )  # fmt: skip

    def query(self, node: Node, attribute: str, *, system: str, dialect: str, into: str = "") -> None:
        """SQL of an attribute; with ``into``, the query fills that relation (a job's destination table)."""
        sql = node.text(attribute)
        if not sql or sql.startswith("{"):
            return
        line, inline = node.source_line(attribute)
        common = {"detector": self.detector, "system": system, "dialect": dialect, "relative": inline}
        if into:
            self.findings.derive(into, sql, line, **common)  # type: ignore[arg-type]
        else:
            self.findings.sql(sql, line, **common)  # type: ignore[arg-type]

    def move(self, source: Dataset | None, target: Dataset | None, line: int) -> None:
        if source is not None and target is not None:
            self.findings.transfer(source, target, line, detector=self.detector, attributes=self.attributes)

    def bigquery(self, name: str) -> Dataset | None:
        return self.resolver.table(name, "bigquery") if name else None


# ------------------------------------------------------------------ handlers


def _bigquery_job(resource: _Resource) -> None:
    node = resource.node
    query = node.block("query")
    if query is not None:
        destination = resource.table_ref(query.block("destination_table"))
        resource.query(query, "query", system="bigquery", dialect="bigquery", into=destination)
    load = node.block("load")
    if load is not None:
        target = resource.bigquery(resource.table_ref(load.block("destination_table")))
        for uri in _strings(load.value("source_uris")):
            resource.move(resource.resolver.from_uri(uri), target, load.line)
    extract = node.block("extract")
    if extract is not None:
        source = resource.bigquery(resource.table_ref(extract.block("source_table")))
        for uri in _strings(extract.value("destination_uris")):
            resource.move(source, resource.resolver.from_uri(uri), extract.line)
    copy = node.block("copy")
    if copy is not None:
        target = resource.bigquery(resource.table_ref(copy.block("destination_table")))
        for table in copy.blocks("source_tables"):
            resource.move(resource.bigquery(resource.table_ref(table)), target, copy.line)


def _scheduled_query(resource: _Resource) -> None:
    node = resource.node
    if node.text("data_source_id") != "scheduled_query":
        return
    params = node.value("params")
    if not isinstance(params, dict):
        return
    sql, template = params.get("query"), params.get("destination_table_name_template")
    if not isinstance(sql, str) or not sql.strip():
        return
    dataset = node.text("destination_dataset_id")
    into = f"{dataset}.{template}" if dataset and isinstance(template, str) and template else ""
    line, _ = node.source_line("params")
    common = {"detector": resource.detector, "system": "bigquery", "dialect": "bigquery", "relative": False}
    if into:
        resource.findings.derive(into, sql, line, **common)  # type: ignore[arg-type]
    else:
        resource.findings.sql(sql, line, **common)  # type: ignore[arg-type]


def _state_machine(resource: _Resource) -> None:
    definition = stepfunctions.load_definition(resource.node.text("definition"))
    if definition is not None:
        name = resource.node.text("name") or resource.resource.name
        attribute = resource.node.attribute("definition")
        written_here = (
            attribute is not None and isinstance(attribute.expr, Call) and attribute.expr.name == "jsonencode"
        )
        inline = written_here or resource.node.source_line("definition")[1]  # not file() / templatefile()
        stepfunctions.analyze(definition, name, resource.findings, resource.resource.line, inline=inline)


def _endpoint(engine: str = "") -> Callable[[_Resource], None]:
    def handle(resource: _Resource) -> None:
        node = resource.node
        endpoint = dms.Endpoint.of(node.value_tree(), resource.resource.name, engine)
        container = endpoint.container(resource.resolver)
        if container is not None:
            resource.findings.access(container, AccessMode.REFERENCE, resource.resource.line,
                                     detector=resource.detector, attributes={**resource.attributes,
                                     "endpoint_type": node.text("endpoint_type") or None})  # fmt: skip

    return handle


def _replication(resource: _Resource) -> None:
    node = resource.node
    endpoints = []
    for key in ("source_endpoint_arn", "target_endpoint_arn"):
        found = node.referenced(key)
        if found is None or not found[0].startswith("aws_dms_"):
            return
        kind, arguments = found
        endpoints.append(dms.Endpoint.of(arguments, kind, "s3" if kind == "aws_dms_s3_endpoint" else ""))
    migration = node.text("migration_type") or node.text("replication_type")
    source, target = endpoints
    dms.replicate(source, target, node.value("table_mappings"), resource.findings, resource.resource.line,
                  attributes={**resource.attributes, "migration_type": migration or None})  # fmt: skip


def _sql(attribute: str, system: str, dialect: str) -> Callable[[_Resource], None]:
    def handle(resource: _Resource) -> None:
        resource.query(resource.node, attribute, system=system, dialect=dialect)

    return handle


def _strings(value: object) -> list[str]:
    items = value if isinstance(value, list) else [value]
    return [item for item in items if isinstance(item, str) and item]


_HANDLERS: Final[dict[str, Callable[[_Resource], None]]] = {
    "google_bigquery_job": _bigquery_job,
    "google_bigquery_data_transfer_config": _scheduled_query,
    "aws_athena_named_query": _sql("query", "glue", "athena"),
    "snowflake_task": _sql("sql_statement", "snowflake", "snowflake"),
    "snowflake_pipe": _sql("copy_statement", "snowflake", "snowflake"),
    "aws_redshiftdata_statement": _sql("sql", "redshift", "redshift"),
    "aws_sfn_state_machine": _state_machine,
    "aws_dms_endpoint": _endpoint(),
    "aws_dms_s3_endpoint": _endpoint("s3"),
    "aws_dms_replication_task": _replication,
    "aws_dms_replication_config": _replication,
}
_TYPES: Final = frozenset(_RESOURCES) | frozenset(_HANDLERS) | TERRAFORM_TABLE_TYPES
