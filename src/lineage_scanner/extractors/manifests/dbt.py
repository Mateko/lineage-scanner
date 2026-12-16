"""dbt ``sources`` / ``models`` property files."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import AccessMode
from lineage_scanner.extractors.manifests.base import Findings, Interpreter, Part, mappings


class DbtPropertiesInterpreter(Interpreter):
    name = "dbt-properties"

    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool:
        return isinstance(document.get("sources"), list) or isinstance(document.get("models"), list)

    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        resolver = findings.context.resolver
        for source in mappings(document.get("sources")):
            if "name" not in source:
                continue
            for table in source.get("tables") or []:
                table_name = table.get("name") if isinstance(table, Mapping) else table
                dataset = resolver.table(f"{source['name']}.{table_name}") if table_name else None
                if dataset is not None:
                    findings.access(
                        dataset,
                        AccessMode.REFERENCE,
                        findings.line(table_name),
                        detector="dbt.source",
                        snippet=f"source {source['name']}.{table_name}",
                        attributes={"schema": source.get("schema")},
                    )
        for model in mappings(document.get("models")):
            dataset = resolver.table(str(model["name"])) if model.get("name") else None
            if dataset is not None:
                findings.access(
                    dataset,
                    AccessMode.REFERENCE,
                    findings.line(model["name"]),
                    detector="dbt.model_doc",
                    snippet=f"model {model['name']}",
                    attributes={"columns": str(len(model.get("columns") or []))},
                )
        return (Part(document),)
