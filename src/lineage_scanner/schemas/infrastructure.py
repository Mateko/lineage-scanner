"""Schema provider for tables declared as infrastructure: CloudFormation, Kubernetes operators and Terraform.

Columns come from the declaration (Glue storage descriptors and partition keys, BigQuery JSON schemas,
Iceberg schemas, Snowflake / Databricks column blocks, Athena view metadata); views without declared columns
become definitions, resolved with the repository's other relations. See
:mod:`lineage_scanner.analysis.iac.tables` for the formats.

Terraform declarations are evaluated against their module - every ``.tf`` file of the directory and its
auto-loaded ``.tfvars`` - so ``dataset_id = google_bigquery_dataset.mart.dataset_id`` and
``schema = file("${path.module}/schemas/trades.json")`` resolve. Prepared with the scan's files, the provider
sees how modules call each other: a child module's tables are declared once per call instance, named by the
call's arguments (``dataset_id = var.dataset``).
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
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
    ModuleInstance,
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
        self._repository: TerraformIndex | None = None
        self._prepared: frozenset[str] = frozenset()
        self._pending: Sequence[SourceFile] = ()

    def supports(self, file: SourceFile) -> bool:
        if file.language is Language.HCL:  # .tfvars too: they change what the module's tables evaluate to
            return is_terraform_file(file.relative_path)
        return file.language in {Language.YAML, Language.JSON}

    def prepare(self, files: Sequence[SourceFile]) -> None:
        """Remember the scan's Terraform files: the repository index is built when a table first needs it."""
        terraform = [f for f in files if f.language is Language.HCL and is_terraform_file(f.relative_path)]
        paths = frozenset(f.relative_path for f in terraform)
        if paths != self._prepared:
            self._prepared, self._pending, self._repository = paths, terraform, None

    def collect(self, file: SourceFile, content: str) -> SchemaFacts:
        facts = SchemaFacts()
        for table in self.tables(file, content):
            name = table.catalog_name
            if not name:
                continue
            if table.columns:
                facts.relations.append(
                    RelationSchema(name, table.columns, SchemaOrigin.DECLARED, file.relative_path, table.fields)
                )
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
                symbols = symbols or self._module(file)
                body = parse(content)
                for module in symbols.instances(directory_of(file.relative_path)):
                    for resource in resources(body, Evaluator(symbols, module), TERRAFORM_TABLE_TYPES):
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
        """The repository's Terraform modules when prepared with the scan's files, else the module (directory)
        of ``file`` alone, read from disk once per directory."""
        if file.relative_path in self._prepared:
            if self._repository is None:
                sources = []
                for item in self._pending:
                    try:
                        sources.append((item.relative_path, item.read_text()))
                    except OSError:
                        continue
                self._repository = TerraformIndex.build(file.root, sources)
            return self._repository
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

    def instances(self, directory: str) -> tuple[ModuleInstance, ...]:
        return self._symbols.instances(directory)

    def symbol(self, module: str, address: str) -> Value:
        return self._symbols.symbol(module, address)

    def read(self, path: str) -> str | None:
        content = self._symbols.read(path)
        if content is not None:
            self.paths.append(path)
        return content

    def files(self, directory: str) -> tuple[str, ...]:
        return self._symbols.files(directory)
