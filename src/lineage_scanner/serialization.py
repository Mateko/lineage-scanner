"""Lossless (de)serialisation of :class:`LineageGraph` to plain JSON-compatible data."""

from __future__ import annotations

from typing import Any, Final

from lineage_scanner import __version__
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import (
    DATASET_LEVEL,
    Access,
    AccessMode,
    ColumnMapping,
    Dataset,
    DatasetKind,
    DatasetSchema,
    Diagnostic,
    Flow,
    Job,
    SchemaField,
    Severity,
    SourceLocation,
    TransformationType,
    freeze_attributes,
)

SCHEMA_VERSION: Final = "1.2"  # 1.1: INDIRECT transformations, dataset-level mappings, task jobs; 1.2: schemas


def graph_to_dict(graph: LineageGraph, *, metadata: dict[str, Any] | None = None) -> dict[str, Any]:
    stats = graph.stats()
    return {
        "schema_version": SCHEMA_VERSION,
        "generator": f"lineage-scanner/{__version__}",
        "metadata": metadata or {},
        "stats": {
            "files": stats.files,
            "jobs": stats.jobs,
            "datasets": stats.datasets,
            "accesses": stats.accesses,
            "flows": stats.flows,
            "column_mappings": stats.column_mappings,
            "diagnostics": stats.diagnostics,
            "datasets_by_kind": stats.datasets_by_kind,
        },
        "datasets": [_dataset(d) | {"id": d.id} for d in graph.datasets.values()],
        "jobs": [_job(j) for j in graph.jobs.values()],
        "accesses": [
            {
                "dataset": a.dataset.id,
                "mode": a.mode.value,
                "job": a.job.id,
                "location": _location(a.location),
                "detector": a.detector,
                "confidence": round(a.confidence, 3),
                "evidence": a.evidence,
                "attributes": dict(a.attributes),
            }
            for a in graph.accesses
        ],
        "flows": [
            {
                "source": f.source.id,
                "target": f.target.id,
                "job": f.job.id,
                "location": _location(f.location),
                "detector": f.detector,
                "confidence": round(f.confidence, 3),
                "columns": [
                    {
                        "target": None if c.is_dataset_level else c.target_column,
                        "source": c.source_column,
                        "type": c.transformation.lineage_type,
                        "transformation": c.transformation.value,
                    }
                    for c in f.columns
                ],
                **({"scope": f.scope} if f.scope else {}),
            }
            for f in graph.flows
        ],
        "diagnostics": [
            {"location": _location(d.location), "message": d.message, "severity": d.severity.value, "source": d.source}
            for d in graph.diagnostics
        ],
        "schemas": [
            {
                "dataset": s.dataset.id,
                "source": s.source,
                "detector": s.detector,
                "fields": [_field(f) for f in s.fields],
            }
            for s in graph.schemas.values()
        ],
    }


def graph_from_dict(data: dict[str, Any]) -> LineageGraph:
    datasets = {
        item["id"]: Dataset(item["namespace"], item["name"], DatasetKind(item.get("kind", "unknown")))
        for item in data.get("datasets", [])
    }
    jobs = {
        item["id"]: Job(
            item["namespace"],
            item["name"],
            item.get("language", "unknown"),
            item.get("path", ""),
            item.get("parent", ""),
            tuple(item.get("upstream", ())),
            item.get("title", ""),
            bool(item.get("entry_point")),
        )
        for item in data.get("jobs", [])
    }
    accesses = [
        Access(
            dataset=datasets[item["dataset"]],
            mode=AccessMode(item["mode"]),
            job=jobs[item["job"]],
            location=_parse_location(item["location"]),
            detector=item["detector"],
            confidence=float(item["confidence"]),
            evidence=item.get("evidence", ""),
            attributes=freeze_attributes(item.get("attributes")),
        )
        for item in data.get("accesses", [])
    ]
    flows = [
        Flow(
            source=datasets[item["source"]],
            target=datasets[item["target"]],
            job=jobs[item["job"]],
            location=_parse_location(item["location"]),
            detector=item["detector"],
            confidence=float(item["confidence"]),
            columns=tuple(
                ColumnMapping(c.get("target") or DATASET_LEVEL, c["source"], TransformationType(c["transformation"]))
                for c in item.get("columns", [])
            ),
            scope=item.get("scope", ""),
        )
        for item in data.get("flows", [])
    ]
    diagnostics = [
        Diagnostic(
            _parse_location(item["location"]), item["message"], Severity(item["severity"]), item.get("source", "")
        )
        for item in data.get("diagnostics", [])
    ]
    schemas = {
        item["dataset"]: DatasetSchema(
            datasets[item["dataset"]],
            tuple(_parse_field(f) for f in item.get("fields", [])),
            item.get("source", ""),
            item.get("detector", ""),
        )
        for item in data.get("schemas", [])
    }
    return LineageGraph(
        datasets=datasets,
        jobs=jobs,
        accesses=accesses,
        flows=flows,
        diagnostics=diagnostics,
        files_scanned=int(data.get("stats", {}).get("files", 0)),
        schemas=schemas,
    )


def _dataset(dataset: Dataset) -> dict[str, str]:
    return {"namespace": dataset.namespace, "name": dataset.name, "kind": dataset.kind.value}


def _field(item: SchemaField) -> dict[str, Any]:
    found: dict[str, Any] = {"name": item.name, "type": item.data_type}
    if item.nullable is not None:
        found["nullable"] = item.nullable
    if item.primary_key:
        found["primary_key"] = True
    if item.description:
        found["description"] = item.description
    if item.references:
        found["references"] = item.references
    return found


def _parse_field(data: dict[str, Any]) -> SchemaField:
    nullable = data.get("nullable")
    return SchemaField(
        str(data["name"]),
        str(data.get("type") or ""),
        None if nullable is None else bool(nullable),
        bool(data.get("primary_key", False)),
        str(data.get("description") or ""),
        str(data.get("references") or ""),
    )


def _location(location: SourceLocation) -> dict[str, Any]:
    return {"path": location.path, "line": location.line, "column": location.column}


def _parse_location(data: dict[str, Any]) -> SourceLocation:
    return SourceLocation(data["path"], int(data.get("line", 0)), int(data.get("column", 0)))


def _job(job: Job) -> dict[str, Any]:
    item: dict[str, Any] = {"id": job.id, "namespace": job.namespace, "name": job.name, "language": job.language}
    if job.path:
        item["path"] = job.path
    if job.parent:
        item["parent"] = job.parent
    if job.upstream:
        item["upstream"] = list(job.upstream)
    if job.title:
        item["title"] = job.title
    if job.entry_point:
        item["entry_point"] = True
    return item
