"""OpenLineage export (https://openlineage.io/spec).

One ``COMPLETE`` RunEvent per job (source file, or orchestrated task and its DAG). Inputs/outputs come from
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

from lineage_scanner import HOMEPAGE, __version__
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import DATASET_LEVEL, Dataset, DatasetSchema, Flow, Job
from lineage_scanner.exporters.base import ExportContext, Exporter

PRODUCER: Final = f"{HOMEPAGE}/lineage-scanner/{__version__}"
_SPEC: Final = "https://openlineage.io/spec"
RUN_EVENT_SCHEMA: Final = f"{_SPEC}/2-0-2/OpenLineage.json#/$defs/RunEvent"
_COLUMN_LINEAGE: Final = f"{_SPEC}/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet"
_SCHEMA: Final = f"{_SPEC}/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet"
_JOB_TYPE: Final = f"{_SPEC}/facets/2-0-3/JobTypeJobFacet.json#/$defs/JobTypeJobFacet"
_SOURCE_LOCATION: Final = f"{_SPEC}/facets/1-0-1/SourceCodeLocationJobFacet.json#/$defs/SourceCodeLocationJobFacet"
_PARENT: Final = f"{_SPEC}/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet"
_DEPENDENCIES: Final = f"{_SPEC}/facets/1-0-1/JobDependenciesRunFacet.json#/$defs/JobDependenciesRunFacet"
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
        downstream: dict[str, list[str]] = defaultdict(list)
        parents: set[tuple[str, str]] = set()
        for job in graph.jobs.values():
            for upstream in job.upstream:
                downstream[upstream].append(job.name)
            if job.parent:
                parents.add((job.namespace, job.parent))
        events = []
        for job_id, job in graph.jobs.items():
            is_parent = (job.namespace, job.name) in parents  # a DAG: its tasks' `parent` facets point at its run
            if not inputs.get(job_id) and not outputs.get(job_id) and not is_parent:
                continue
            run: dict[str, Any] = {"runId": _run_id(job.namespace, job.name)}
            facets = self._run_facets(job, downstream.get(job.name, []))
            if facets:
                run["facets"] = facets
            events.append(
                {
                    "eventType": "COMPLETE",
                    "eventTime": context.generated_at,
                    "producer": PRODUCER,
                    "schemaURL": RUN_EVENT_SCHEMA,
                    "run": run,
                    "job": {
                        "namespace": job.namespace,
                        "name": job.name,
                        "facets": self._job_facets(job, context, is_parent=is_parent),
                    },
                    "inputs": [
                        _dataset(d, _schema_facets(graph.schemas.get(d.id))) for d in inputs.get(job_id, {}).values()
                    ],
                    "outputs": [
                        _dataset(d, self._output_facets(d, flows_by_job[job_id], graph.schemas.get(d.id)))
                        for d in outputs.get(job_id, {}).values()
                    ],
                }
            )
        return events

    @staticmethod
    def _run_facets(job: Job, downstream: list[str]) -> dict[str, Any]:
        """``parent`` (the DAG run of a task) and ``jobDependencies`` (task ordering), as Airflow reports them."""
        facets: dict[str, Any] = {}
        if job.parent:
            facets["parent"] = {
                "_producer": PRODUCER,
                "_schemaURL": _PARENT,
                "run": {"runId": _run_id(job.namespace, job.parent)},
                "job": {"namespace": job.namespace, "name": job.parent},
            }
        if job.upstream or downstream:

            def dependency(name: str) -> dict[str, Any]:
                return {"job": {"namespace": job.namespace, "name": name}, "dependency_type": "DIRECT_INVOCATION",
                        "sequence_trigger_rule": "FINISH_TO_START"}  # fmt: skip

            facets["jobDependencies"] = {
                "_producer": PRODUCER,
                "_schemaURL": _DEPENDENCIES,
                "upstream": [dependency(name) for name in job.upstream],
                "downstream": [dependency(name) for name in sorted(downstream)],
            }
        return facets

    @staticmethod
    def _job_facets(job: Job, context: ExportContext, *, is_parent: bool = False) -> dict[str, Any]:
        root = context.root.rstrip("/")
        job_type = "TASK" if job.parent else "DAG" if is_parent else _JOB_TYPES.get(job.language, "SCRIPT")
        return {
            "jobType": {
                "_producer": PRODUCER,
                "_schemaURL": _JOB_TYPE,
                "processingType": "BATCH",
                "integration": "LINEAGE_SCANNER",
                "jobType": job_type,
            },
            "sourceCodeLocation": {
                "_producer": PRODUCER,
                "_schemaURL": _SOURCE_LOCATION,
                "type": "file",
                "url": f"file://{root}/{job.source_path}" if root else f"file://{job.source_path}",
                "path": job.source_path,
            },
        }

    @staticmethod
    def _output_facets(dataset: Dataset, flows: Iterable[Flow], schema: DatasetSchema | None = None) -> dict[str, Any]:
        """``schema`` + ``columnLineage`` facets of an output dataset.

        Per-column dependencies go to ``fields``; dataset-wide INDIRECT ones (filters, joins, grouping,
        sorting) to the facet's ``dataset`` list, as the spec recommends over repeating them for every field.
        Each input field appears once per output field with all of its transformations. The ``schema`` facet
        lists the fields a schema declares (with their types and descriptions), then the other output fields.
        """
        fields: dict[str, dict[tuple[str, str, str], list[dict[str, Any]]]] = defaultdict(dict)
        for flow in flows:
            if flow.target.id != dataset.id:
                continue
            for column in flow.columns:
                key = (flow.source.namespace, flow.source.name, column.source_column)
                transformation = {
                    "type": column.transformation.lineage_type,
                    "subtype": column.transformation.value,
                    "description": "",
                    "masking": False,
                }
                transformations = fields[column.target_column].setdefault(key, [])
                if transformation not in transformations:
                    transformations.append(transformation)
        if not fields:
            return _schema_facets(schema)
        dataset_level = fields.pop(DATASET_LEVEL, {})
        facet: dict[str, Any] = {
            "_producer": PRODUCER,
            "_schemaURL": _COLUMN_LINEAGE,
            "fields": {name: {"inputFields": _input_fields(inputs)} for name, inputs in fields.items()},
        }
        if dataset_level:
            facet["dataset"] = _input_fields(dataset_level)
        return {"columnLineage": facet, **_schema_facets(schema, fields)}


def _schema_facets(schema: DatasetSchema | None, others: Iterable[str] = ()) -> dict[str, Any]:
    """The ``schema`` facet: the fields ``schema`` declares, then ``others`` (``{}`` when there are none)."""
    fields: dict[str, dict[str, str]] = {}
    for item in schema.fields if schema is not None else ():
        fields[item.name] = {"name": item.name} | {
            key: value for key, value in (("type", item.data_type), ("description", item.description)) if value
        }
    for name in others:
        fields.setdefault(name, {"name": name})
    if not fields:
        return {}
    return {"schema": {"_producer": PRODUCER, "_schemaURL": _SCHEMA, "fields": list(fields.values())}}


def _input_fields(inputs: dict[tuple[str, str, str], list[dict[str, Any]]]) -> list[dict[str, Any]]:
    return [
        {"namespace": namespace, "name": name, "field": field, "transformations": transformations}
        for (namespace, name, field), transformations in inputs.items()
    ]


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
    headers = {"Content-Type": "application/json", "User-Agent": f"lineage-scanner/{__version__} (+{HOMEPAGE})"}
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


def _run_id(namespace: str, name: str) -> str:
    """Stable run id per job, so a task's ``parent`` facet points at its DAG's event."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"lineage-scanner:{namespace}::{name}"))
