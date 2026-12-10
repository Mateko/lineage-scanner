"""Terraform / HCL: data stores declared as infrastructure."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Final

from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import AccessMode, Dataset, DatasetKind, ExtractionResult
from lineage_scanner.extractors.base import Extractor

_BLOCK: Final = re.compile(r'^\s*(?P<block>resource|data)\s+"(?P<type>[\w\-]+)"\s+"(?P<name>[\w\-]+)"\s*\{', re.M)
_ATTRIBUTE: Final = re.compile(r'^\s*(?P<key>[\w\-]+)\s*=\s*"(?P<value>[^"\n]*)"', re.M)
_INTERPOLATION: Final = re.compile(r"\$\{([^}]*)\}")


@dataclass(frozen=True, slots=True)
class _Mapping:
    kind: DatasetKind
    system: str
    template: str  # attribute names in braces; ``{_name}`` = resource label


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
    "snowflake_stage": _Mapping(K.OBJECT_STORE, "stage", "{database}.{schema}.{name|_name}"),
    "databricks_table": _Mapping(K.TABLE, "databricks", "{catalog_name}.{schema_name}.{name|_name}"),
    "databricks_sql_table": _Mapping(K.TABLE, "databricks", "{catalog_name}.{schema_name}.{name|_name}"),
    "confluent_kafka_topic": _Mapping(K.STREAM, "kafka", "{topic_name|_name}"),
    "kafka_topic": _Mapping(K.STREAM, "kafka", "{name|_name}"),
    "mongodbatlas_cluster": _Mapping(K.DATABASE, "mongodb", "{name|_name}"),
    "postgresql_database": _Mapping(K.DATABASE, "postgres", "{name|_name}"),
    "mysql_database": _Mapping(K.DATABASE, "mysql", "{name|_name}"),
}
_ENGINES: Final[dict[str, str]] = {
    "aurora-postgresql": "postgres", "postgres": "postgres", "aurora-mysql": "mysql", "aurora": "mysql",
    "mysql": "mysql", "mariadb": "mysql", "sqlserver-ee": "sqlserver", "sqlserver-se": "sqlserver",
    "sqlserver-ex": "sqlserver", "sqlserver-web": "sqlserver", "oracle-ee": "oracle", "oracle-se2": "oracle",
}  # fmt: skip


class TerraformExtractor(Extractor):
    name = "terraform"
    priority = 20

    def supports(self, file: SourceFile, head: str) -> bool:
        return file.language is Language.HCL

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        result = self.new_result(file)
        for block_type, resource, label, body, line in _blocks(content):
            mapping = _RESOURCES.get(resource)
            if mapping is None:
                continue
            attributes = {m.group("key"): _clean(m.group("value")) for m in _ATTRIBUTE.finditer(body)}
            attributes["_name"] = label
            name = _render(mapping.template, attributes)
            system = _render(mapping.system, attributes) if "{" in mapping.system else mapping.system
            system = _ENGINES.get(system, system)
            if not system or "{" in system:
                system = "database"
            dataset = (
                Dataset(f"{system}://{name}", "/", mapping.kind)
                if mapping.kind is DatasetKind.OBJECT_STORE and system in {"s3", "gs"}
                else Dataset(system, name, mapping.kind)
            )
            result.accesses.append(
                self.access(
                    file,
                    dataset,
                    AccessMode.REFERENCE,
                    line,
                    detector="terraform.resource",
                    snippet=f'{block_type} "{resource}" "{label}"',
                    attributes={"terraform_address": f"{resource}.{label}", "block": block_type},
                )
            )
        return result.deduplicated()


def _blocks(content: str) -> Iterator[tuple[str, str, str, str, int]]:
    for match in _BLOCK.finditer(content):
        depth = 1
        index = match.end()
        while index < len(content) and depth:
            depth += {"{": 1, "}": -1}.get(content[index], 0)
            index += 1
        body = content[match.end() : index - 1]
        line = content.count("\n", 0, match.start()) + 1
        yield match.group("block"), match.group("type"), match.group("name"), body, line


def _render(template: str, attributes: dict[str, str]) -> str:
    def substitute(match: re.Match[str]) -> str:
        for key in match.group(1).split("|"):
            if attributes.get(key):
                return attributes[key]
        return "{" + match.group(1).split("|")[0] + "}"

    return re.sub(r"\{([^{}]+)\}", substitute, template)


def _clean(value: str) -> str:
    return _INTERPOLATION.sub(lambda m: "{" + m.group(1).strip() + "}", value)
