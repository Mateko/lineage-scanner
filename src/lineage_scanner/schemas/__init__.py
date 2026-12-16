"""Schema discovery: table columns from DDL, dbt projects, ORM models and schema files, for schema-aware SQL lineage."""

from lineage_scanner.schemas.collector import SchemaCollection, SchemaCollector
from lineage_scanner.schemas.formats import SchemaFormatError
from lineage_scanner.schemas.infrastructure import InfrastructureSchemaProvider
from lineage_scanner.schemas.orm import OrmSchemaProvider
from lineage_scanner.schemas.providers import (
    BUILTIN_SCHEMA_PROVIDERS,
    DbtProjectProvider,
    DbtPropertiesProvider,
    SchemaFacts,
    SchemaProvider,
    SqlSchemaProvider,
    read_schema_file,
)

__all__ = [
    "BUILTIN_SCHEMA_PROVIDERS",
    "DbtProjectProvider",
    "DbtPropertiesProvider",
    "InfrastructureSchemaProvider",
    "OrmSchemaProvider",
    "SchemaCollection",
    "SchemaCollector",
    "SchemaFacts",
    "SchemaFormatError",
    "SchemaProvider",
    "SqlSchemaProvider",
    "read_schema_file",
]
