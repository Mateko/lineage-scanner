"""Schema provider for tables declared as infrastructure: CloudFormation, Kubernetes operators and Terraform.

Columns come from the declaration (Glue storage descriptors and partition keys, BigQuery JSON schemas,
Iceberg schemas, Snowflake / Databricks column blocks, Athena view metadata); views without declared columns
become definitions, resolved with the repository's other relations. See
:mod:`lineage_scanner.analysis.iac.tables` for the formats.

Terraform declarations are evaluated against their module - every ``.tf`` file of the directory and its
auto-loaded ``.tfvars`` - so ``dataset_id = google_bigquery_dataset.mart.dataset_id`` and
``schema = file("${path.module}/schemas/trades.json")`` resolve.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Final

from lineage_scanner.analysis.iac.cloudformation import CloudFormationTemplate, intrinsics, is_template
from lineage_scanner.analysis.iac.documents import load_documents
from lineage_scanner.analysis.iac.hcl import parse
from lineage_scanner.analysis.iac.tables import (
    TERRAFORM_TABLE_TYPES,
    TableDefinition,
    cloudformation_tables,
    kubernetes_table,
    terraform_table,
)
from lineage_scanner.analysis.iac.terraform import (
    Evaluator,
    TerraformIndex,
    TerraformSymbols,
    Value,
    directory_of,
    is_terraform_file,
    resources,
)
from lineage_scanner.analysis.sql.analyzer import SqlAnalyzer
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaOrigin
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.schemas.base import SchemaFacts, SchemaProvider

_DOCUMENT_HINTS: Final = ("AWS::Glue::Table", "AWS::S3Tables::Table", "BigQueryTable", "CatalogTable", "bigquery.gcp")


class InfrastructureSchemaProvider(SchemaProvider):
    """Glue, S3 Tables, BigQuery, Snowflake and Databricks tables and views declared as infrastructure."""

    name = "infrastructure"

    def __init__(self, analyzer: SqlAnalyzer | None = None) -> None:
        self._analyzer = analyzer or SqlAnalyzer()
        self._modules: dict[tuple[Path, str], TerraformIndex] = {}

    def supports(self, file: SourceFile) -> bool:
        if file.language is Language.HCL:  # .tfvars too: they change what the module's tables evaluate to
            return is_terraform_file(file.relative_path)
        return file.language in {Language.YAML, Language.JSON}

    def collect(self, file: SourceFile, content: str) -> SchemaFacts:
        facts = SchemaFacts()
        for table in self.tables(file, content):
            name = table.catalog_name
            if not name:
                continue
            if table.columns:
                facts.relations.append(RelationSchema(name, table.columns, SchemaOrigin.DECLARED, file.relative_path))
            elif table.query:
                definition = self._analyzer.preferring(table.dialect).query_definition(name, table.query)
                if definition is not None:
                    facts.definitions.append(definition)
        return facts

    def inputs(self, file: SourceFile) -> Iterator[Path]:
        """Files ``file()`` / ``templatefile()`` read while the module's tables are evaluated."""
        if file.language is not Language.HCL:
            return
        try:
            content = file.read_text()
        except OSError:
            return
        reads = _Reads(self._module(file))
        for _ in self.tables(file, content, reads):
            pass
        yield from (file.root / path for path in dict.fromkeys(reads.paths))

    def tables(
        self, file: SourceFile, content: str, symbols: TerraformSymbols | None = None
    ) -> Iterator[TableDefinition]:
        if file.language is Language.HCL:
            if any(kind in content for kind in TERRAFORM_TABLE_TYPES):
                evaluator = Evaluator(symbols or self._module(file), directory_of(file.relative_path))
                for resource in resources(parse(content), evaluator, TERRAFORM_TABLE_TYPES):
                    table = terraform_table(resource)
                    if table is not None:
                        yield table
            return
        if not any(hint in content for hint in _DOCUMENT_HINTS):
            return
        for document in load_documents(content, json_text=file.language is Language.JSON):
            if not isinstance(document, dict):
                continue
            if is_template(document):
                yield from cloudformation_tables(CloudFormationTemplate(intrinsics(document)))
            else:
                table = kubernetes_table(document)
                if table is not None:
                    yield table

    def _module(self, file: SourceFile) -> TerraformIndex:
        """The evaluated Terraform module (directory) of ``file``, read from disk once per directory."""
        root, directory = file.root, directory_of(file.relative_path)
        key = (root, directory)
        if key not in self._modules:
            folder = root / directory
            sources = []
            for path in sorted(folder.iterdir()) if folder.is_dir() else ():
                relative = f"{directory}/{path.name}" if directory else path.name
                if path.is_file() and is_terraform_file(relative):
                    try:
                        sources.append((relative, path.read_text(encoding="utf-8", errors="replace")))
                    except OSError:
                        continue
            self._modules[key] = TerraformIndex.build(root, sources)
        return self._modules[key]


class _Reads:
    """Records the files evaluation reads (part of the schema catalog's cache key)."""

    __slots__ = ("_symbols", "paths")

    def __init__(self, symbols: TerraformSymbols) -> None:
        self._symbols = symbols
        self.paths: list[str] = []

    def symbol(self, directory: str, address: str) -> Value:
        return self._symbols.symbol(directory, address)

    def read(self, path: str) -> str | None:
        content = self._symbols.read(path)
        if content is not None:
            self.paths.append(path)
        return content

    def files(self, directory: str) -> tuple[str, ...]:
        return self._symbols.files(directory)
