"""OpenLineage export (https://openlineage.io/spec).

One ``COMPLETE`` RunEvent per job (source file). Inputs/outputs come from
READ/WRITE accesses; outputs carry ``schema`` and ``columnLineage`` facets
built from column mappings. Events are deterministic (``runId`` is a UUIDv5 of
the job id) so repeated scans are idempotent for consumers such as Marquez,
DataHub, OpenMetadata, Atlan or Google Dataplex.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
import uuid
from collections import defaultdict
from collections.abc import Iterable, Sequence
from typing import Any, Final

from lineage_scanner import __version__
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import Dataset, Flow, Job
from lineage_scanner.exporters.base import ExportContext, Exporter

PRODUCER: Final = f"urn:lineage-scanner:{__version__}"
_SPEC: Final = "https://openlineage.io/spec"
RUN_EVENT_SCHEMA: Final = f"{_SPEC}/2-0-2/OpenLineage.json#/$defs/RunEvent"
_COLUMN_LINEAGE: Final = f"{_SPEC}/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet"
_SCHEMA: Final = f"{_SPEC}/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet"
_JOB_TYPE: Final = f"{_SPEC}/facets/2-0-3/JobTypeJobFacet.json#/$defs/JobTypeJobFacet"
_SOURCE_LOCATION: Final = f"{_SPEC}/facets/1-0-1/SourceCodeLocationJobFacet.json#/$defs/SourceCodeLocationJobFacet"
_JOB_TYPES: Final[dict[str, str]] = {"sql": "SQL", "notebook": "NOTEBOOK", "hcl": "INFRASTRUCTURE"}


class OpenLineageExporter(Exporter):
    name = "openlineage"
    extension = "ndjson"
    description = "OpenLineage RunEvents, one JSON object per line"

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        return "".join(json.dumps(event, ensure_ascii=False) + "\n" for event in self.events(graph, context))

    def events(self, graph: LineageGraph, context: ExportContext) -> list[dict[str, Any]]:
        inputs: dict[str, dict[str, Dataset]] = defaultdict(dict)
        outputs: dict[str, dict[str, Dataset]] = defaultdict(dict)
        for access in graph.accesses:
            if access.mode.reads:
                inputs[access.job.id][access.dataset.id] = access.dataset
            if access.mode.writes:
                outputs[access.job.id][access.dataset.id] = access.dataset
        flows_by_job: dict[str, list[Flow]] = defaultdict(list)
        for flow in graph.flows:
            flows_by_job[flow.job.id].append(flow)
            inputs[flow.job.id].setdefault(flow.source.id, flow.source)
            outputs[flow.job.id].setdefault(flow.target.id, flow.target)
        events = []
        for job_id, job in graph.jobs.items():
            if not inputs.get(job_id) and not outputs.get(job_id):
                continue
            events.append(
                {
                    "eventType": "COMPLETE",
                    "eventTime": context.generated_at,
                    "producer": PRODUCER,
                    "schemaURL": RUN_EVENT_SCHEMA,
                    "run": {"runId": str(uuid.uuid5(uuid.NAMESPACE_URL, f"lineage-scanner:{job_id}"))},
                    "job": {"namespace": job.namespace, "name": job.name, "facets": self._job_facets(job, context)},
                    "inputs": [_dataset(d) for d in inputs[job_id].values()],
                    "outputs": [
                        _dataset(d, self._output_facets(d, flows_by_job[job_id])) for d in outputs[job_id].values()
                    ],
                }
            )
        return events

    @staticmethod
    def _job_facets(job: Job, context: ExportContext) -> dict[str, Any]:
        root = context.root.rstrip("/")
        return {
            "jobType": {
                "_producer": PRODUCER,
                "_schemaURL": _JOB_TYPE,
                "processingType": "BATCH",
                "integration": "LINEAGE_SCANNER",
                "jobType": _JOB_TYPES.get(job.language, "SCRIPT"),
            },
            "sourceCodeLocation": {
                "_producer": PRODUCER,
                "_schemaURL": _SOURCE_LOCATION,
                "type": "file",
                "url": f"file://{root}/{job.name}" if root else f"file://{job.name}",
                "path": job.name,
            },
        }

    @staticmethod
    def _output_facets(dataset: Dataset, flows: Iterable[Flow]) -> dict[str, Any]:
        fields: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for flow in flows:
            if flow.target.id != dataset.id:
                continue
            for column in flow.columns:
                fields[column.target_column].append(
                    {
                        "namespace": flow.source.namespace,
                        "name": flow.source.name,
                        "field": column.source_column,
                        "transformations": [
                            {
                                "type": "DIRECT",
                                "subtype": column.transformation.value,
                                "description": "",
                                "masking": False,
                            }
                        ],
                    }
                )
        if not fields:
            return {}
        return {
            "schema": {"_producer": PRODUCER, "_schemaURL": _SCHEMA, "fields": [{"name": name} for name in fields]},
            "columnLineage": {
                "_producer": PRODUCER,
                "_schemaURL": _COLUMN_LINEAGE,
                "fields": {name: {"inputFields": inputs} for name, inputs in fields.items()},
            },
        }


def _dataset(dataset: Dataset, facets: dict[str, Any] | None = None) -> dict[str, Any]:
    return {"namespace": dataset.namespace, "name": dataset.name, "facets": facets or {}}


class OpenLineageTransportError(RuntimeError):
    """Raised when an OpenLineage backend rejects events."""


def emit_events(
    events: Sequence[dict[str, Any]], url: str, *, api_key: str | None = None, timeout: float = 10.0
) -> int:
    """POST events to an OpenLineage HTTP endpoint (e.g. Marquez ``/api/v1/lineage``)."""
    endpoint = url if url.rstrip("/").endswith("/lineage") else url.rstrip("/") + "/api/v1/lineage"
    if not endpoint.startswith(("http://", "https://")):
        raise OpenLineageTransportError(f"Unsupported URL scheme: {endpoint}")
    headers = {"Content-Type": "application/json", "User-Agent": f"lineage-scanner/{__version__}"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    sent = 0
    for event in events:
        request = urllib.request.Request(  # noqa: S310 - scheme validated above
            endpoint, data=json.dumps(event).encode(), headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
                if response.status >= 300:
                    raise OpenLineageTransportError(f"{endpoint} answered HTTP {response.status}")
        except urllib.error.URLError as error:
            raise OpenLineageTransportError(f"Cannot send event to {endpoint}: {error}") from error
        sent += 1
    return sent
