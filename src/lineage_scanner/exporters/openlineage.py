"""OpenLineage export (https://openlineage.io/spec).

One ``COMPLETE`` RunEvent per job (source file, or orchestrated task and its DAG). Inputs/outputs come from
READ/WRITE accesses; outputs carry ``schema`` and ``columnLineage`` facets
built from column mappings. Events are deterministic (``runId`` is a UUIDv5 of
the job id) so repeated scans are idempotent for consumers such as Marquez,
DataHub, OpenMetadata, Atlan or Google Dataplex. A dataset no job reads or writes, only mentions, is a
DatasetEvent.

What a scan knows beyond the standard facets goes to custom ones, which consumers that do not know them ignore
(``spec/facets`` describes them):

* ``ddl_constraints`` of a dataset: nullability, primary and foreign keys, as ddl-harvester sends them;
* ``lineageScanner_declaration`` of a dataset: where its schema is declared, and which fields only lineage names;
* ``lineageScanner_evidence`` of a job: where in the code each use of data and each flow is, and how sure it is;
* ``lineageScanner_diagnostics`` of the first job: the files that could not be read, or not completely, so a consumer
  can tell "no flow" from "not read";
* ``lineageScanner_areas`` of the first job: the areas people decided on (``.lineage-areas.yml``).
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
import uuid
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, Final

from lineage_scanner import HOMEPAGE, __version__
from lineage_scanner.analysis.code.modules import module_name
from lineage_scanner.areas import AreaPlan
from lineage_scanner.discovery.files import is_test_path
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.domain.models import (
    DATASET_LEVEL,
    Access,
    Dataset,
    DatasetKind,
    DatasetSchema,
    Diagnostic,
    Flow,
    Job,
)
from lineage_scanner.domain.redaction import evidence
from lineage_scanner.exporters.base import ExportContext, Exporter

PRODUCER: Final = f"{HOMEPAGE}/lineage-scanner/{__version__}"
_SPEC: Final = "https://openlineage.io/spec"
RUN_EVENT_SCHEMA: Final = f"{_SPEC}/2-0-2/OpenLineage.json#/$defs/RunEvent"
DATASET_EVENT_SCHEMA: Final = f"{_SPEC}/2-0-2/OpenLineage.json#/$defs/DatasetEvent"
_COLUMN_LINEAGE: Final = f"{_SPEC}/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet"
_SCHEMA: Final = f"{_SPEC}/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet"
_JOB_TYPE: Final = f"{_SPEC}/facets/2-0-3/JobTypeJobFacet.json#/$defs/JobTypeJobFacet"
_SOURCE_LOCATION: Final = f"{_SPEC}/facets/1-0-1/SourceCodeLocationJobFacet.json#/$defs/SourceCodeLocationJobFacet"
_PARENT: Final = f"{_SPEC}/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet"
_DEPENDENCIES: Final = f"{_SPEC}/facets/1-0-1/JobDependenciesRunFacet.json#/$defs/JobDependenciesRunFacet"
_DATASET_TYPE: Final = f"{_SPEC}/facets/1-0-1/DatasetTypeDatasetFacet.json#/$defs/DatasetTypeDatasetFacet"
_CONSTRAINTS: Final = (
    "https://raw.githubusercontent.com/Mateko/ddl-harvester/v0.1.0/spec/facets/DdlConstraintsDatasetFacet.json"
    "#/$defs/DdlConstraintsDatasetFacet"
)
_OWN_FACETS: Final = f"https://raw.githubusercontent.com/Mateko/lineage-scanner/v{__version__}/spec/facets"
_JOB_TYPES: Final[dict[str, str]] = {"sql": "SQL", "notebook": "NOTEBOOK", "hcl": "INFRASTRUCTURE"}


class OpenLineageExporter(Exporter):
    name = "openlineage"
    extension = "ndjson"
    description = "OpenLineage events, one JSON object per line (Marquez, DataHub, OpenMetadata, Entitix)"
    imports_into_entitix = True

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        return "".join(json.dumps(event, ensure_ascii=False) + "\n" for event in self.events(graph, context))

    def events(self, graph: LineageGraph, context: ExportContext) -> list[dict[str, Any]]:
        inputs: dict[str, dict[str, Dataset]] = defaultdict(dict)
        outputs: dict[str, dict[str, Dataset]] = defaultdict(dict)
        accesses_by_job: dict[str, list[Access]] = defaultdict(list)
        for access in graph.accesses:
            accesses_by_job[access.job.id].append(access)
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
        reported = {
            job_id: job
            for job_id, job in graph.jobs.items()
            # a DAG has no data of its own: its tasks' `parent` facets point at its run
            if job_id in accesses_by_job or job_id in flows_by_job or job.parent or (job.namespace, job.name) in parents
        }
        lending = _Lending(graph, reported)
        tables = _tables(graph)
        described = {key: _dataset_facets(d, graph.schemas.get(key), tables) for key, d in graph.datasets.items()}
        events: list[dict[str, Any]] = []
        for job_id, job in reported.items():
            run: dict[str, Any] = {"runId": _run_id(job.namespace, job.name)}
            facets = self._run_facets(job, downstream.get(job.name, []))
            if facets:
                run["facets"] = facets
            job_facets = self._job_facets(job, context, is_parent=(job.namespace, job.name) in parents)
            job_facets["lineageScanner_evidence"] = _evidence(
                job, accesses_by_job.get(job_id, ()), flows_by_job.get(job_id, ()), lending
            )
            if not events and graph.diagnostics:
                job_facets["lineageScanner_diagnostics"] = _diagnostics(graph.diagnostics)
            if not events and context.areas:
                job_facets["lineageScanner_areas"] = _areas(context.areas)
            events.append(
                {
                    "eventType": "COMPLETE",
                    "eventTime": context.generated_at,
                    "producer": PRODUCER,
                    "schemaURL": RUN_EVENT_SCHEMA,
                    "run": run,
                    "job": {"namespace": job.namespace, "name": job.name, "facets": job_facets},
                    "inputs": [
                        _dataset(d, {**_schema_facets(graph.schemas.get(d.id)), **described[d.id]})
                        for d in inputs.get(job_id, {}).values()
                    ],
                    "outputs": [
                        _dataset(
                            d,
                            _with_inferred(
                                self._output_facets(d, flows_by_job.get(job_id, ()), graph.schemas.get(d.id)),
                                described[d.id],
                                graph.schemas.get(d.id),
                            ),
                        )
                        for d in outputs.get(job_id, {}).values()
                    ],
                }
            )
        moved = {key for found in (*inputs.values(), *outputs.values()) for key in found}
        events.extend(
            {
                "eventTime": context.generated_at,
                "producer": PRODUCER,
                "schemaURL": DATASET_EVENT_SCHEMA,
                "dataset": _dataset(dataset, {**_schema_facets(graph.schemas.get(key)), **described[key]}),
            }
            for key, dataset in graph.datasets.items()
            if key not in moved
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


def _with_inferred(facets: dict[str, Any], described: dict[str, Any], schema: DatasetSchema | None) -> dict[str, Any]:
    """The facets of an output, saying which fields of its ``schema`` no schema declares."""
    declared = {f.name for f in schema.fields} if schema is not None else set()
    fields = [f["name"] for f in facets.get("schema", {}).get("fields", ())]
    declaration = {**described["lineageScanner_declaration"], "inferred": [f for f in fields if f not in declared]}
    return {**facets, **described, "lineageScanner_declaration": declaration}


def _dataset_facets(
    dataset: Dataset, schema: DatasetSchema | None, tables: Mapping[tuple[str, str], Dataset]
) -> dict[str, Any]:
    """What a dataset is, where its schema is declared, and the keys and nullability it declares."""
    facets: dict[str, Any] = {}
    if dataset.kind is not DatasetKind.UNKNOWN:
        facets["datasetType"] = {
            "_producer": PRODUCER, "_schemaURL": _DATASET_TYPE, "datasetType": dataset.kind.value.upper(),
        }  # fmt: skip
    facets["lineageScanner_declaration"] = {
        **_own_facet("LineageScannerDeclarationDatasetFacet"),
        "source": schema.source if schema is not None else "",
        "inferred": [],
    }
    constraints = _constraints(dataset, schema, tables) if schema is not None else {}
    if constraints:
        facets["ddl_constraints"] = {"_producer": PRODUCER, "_schemaURL": _CONSTRAINTS, "complete": False} | constraints
    return facets


def _constraints(
    dataset: Dataset, schema: DatasetSchema, tables: Mapping[tuple[str, str], Dataset]
) -> dict[str, list[Any]]:
    keys = [f.name for f in schema.fields if f.primary_key]
    nullable = [{"name": f.name, "nullable": f.nullable} for f in schema.fields if f.nullable is not None]
    foreign = []
    for item in schema.fields:
        referred = item.references.lower()
        table, _, column = item.references.rpartition(".")
        whole = _table(tables, dataset.namespace, referred)
        target = whole or _table(tables, dataset.namespace, table.lower())
        if target is not None:
            fields = [] if whole is not None else [column]
            references = {"namespace": target.namespace, "name": target.name, "fields": fields}
            foreign.append({"fields": [item.name], "references": references})
    found: dict[str, list[Any]] = {"primaryKey": keys, "foreignKeys": foreign, "fields": nullable}
    return {name: values for name, values in found.items() if values}


def _tables(graph: LineageGraph) -> dict[tuple[str, str], Dataset]:
    """The tables by namespace and by name alone (namespace ``""``), whatever the case."""
    tables: dict[tuple[str, str], Dataset] = {}
    for dataset in graph.datasets.values():
        if dataset.kind is DatasetKind.TABLE:
            tables[dataset.namespace, dataset.name.lower()] = dataset
            tables["", dataset.name.lower()] = dataset
    return tables


def _table(tables: Mapping[tuple[str, str], Dataset], namespace: str, name: str) -> Dataset | None:
    return (tables.get((namespace, name)) or tables.get(("", name))) if name else None


class _Lending:
    """What Python modules do for each other: the functions of a module others call, and the modules it uses.

    A consumer that wants one process per request rather than one per file needs it: what a service does is part of
    what the handlers that call it do.
    """

    def __init__(self, graph: LineageGraph, reported: Mapping[str, Job]) -> None:
        modules = (j for j in graph.jobs.values() if j.language == "python" and not j.parent)
        jobs = {module_name(j.source_path): j.id for j in modules}

        def of(name: str) -> tuple[str, str]:  # the job of the module a name is of (the longest), and the name in it
            module = name.rpartition(".")[0]
            while module and module not in jobs:
                module = module.rpartition(".")[0]
            return (jobs[module], name.removeprefix(f"{module}.")) if module else ("", "")

        self.functions: dict[str, set[str]] = defaultdict(set)
        for caller, called in graph.calls.items():
            if caller in graph.jobs and not is_test_path(graph.jobs[caller].source_path):
                for job, function in map(of, called):
                    if job and job != caller:
                        self.functions[job].add(function)
        self._uses = {job: {found for found, _ in map(of, names) if found} for job, names in graph.uses.items()}
        self._reported = reported

    def uses(self, job_id: str) -> list[str]:
        """The names of the jobs with data a module uses, directly or through modules without any."""
        found: set[str] = set()
        pending = [job_id]
        seen = {job_id}
        while pending:
            for used in self._uses.get(pending.pop(), ()):
                if used not in seen:
                    seen.add(used)
                    if used in self._reported:
                        found.add(self._reported[used].name)
                    else:
                        pending.append(used)
        return sorted(found)


def _evidence(job: Job, accesses: Iterable[Access], flows: Iterable[Flow], lending: _Lending) -> dict[str, Any]:
    facet: dict[str, Any] = _own_facet("LineageScannerEvidenceJobFacet")
    facet["language"] = job.language
    if job.title:
        facet["title"] = job.title
    if job.entry_point:
        facet["entryPoint"] = True
    if lent := lending.functions.get(job.id):
        facet["lends"] = sorted(lent)
    if uses := lending.uses(job.id):
        facet["uses"] = uses
    facet["accesses"] = [
        {
            "namespace": a.dataset.namespace,
            "name": a.dataset.name,
            "mode": a.mode.value,
            **_found(a, job),
            **({"attributes": dict(a.attributes)} if a.attributes else {}),
        }
        for a in accesses
    ]
    facet["flows"] = [
        {
            "source": {"namespace": f.source.namespace, "name": f.source.name},
            "target": {"namespace": f.target.namespace, "name": f.target.name},
            **_found(f, job),
            **({"scope": f.scope} if f.scope else {}),
        }
        for f in flows
    ]
    return facet


def _found(evidence: Access | Flow, job: Job) -> dict[str, Any]:
    """Where evidence is (its file only where it is not the job's), what found it and how sure it is."""
    location = evidence.location
    where: dict[str, Any] = {"path": location.path} if location.path != job.source_path else {}
    where["line"] = location.line
    if location.column:
        where["column"] = location.column
    return {**where, "detector": evidence.detector, "confidence": evidence.confidence}


def _diagnostics(found: Iterable[Diagnostic]) -> dict[str, Any]:
    return {
        **_own_facet("LineageScannerDiagnosticsJobFacet"),
        "diagnostics": [
            {
                "path": d.location.path,
                **({"line": d.location.line} if d.location.line else {}),
                "severity": d.severity.value,
                "message": evidence(d.message),
            }
            for d in found
        ],
    }


def _areas(plan: AreaPlan) -> dict[str, Any]:
    return {
        **_own_facet("LineageScannerAreasJobFacet"),
        "areas": [{"name": name, "members": list(members)} for name, members in plan.areas.items()],
        "systems": [{"name": name, "areas": list(areas)} for name, areas in plan.systems.items()],
    }


def _own_facet(name: str) -> dict[str, Any]:
    return {"_producer": PRODUCER, "_schemaURL": f"{_OWN_FACETS}/{name}.json#/$defs/{name}"}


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
    events: Sequence[dict[str, Any]],
    url: str,
    *,
    api_key: str | None = None,
    timeout: float = 10.0,
    batch: bool = False,
) -> int:
    """POST events to an OpenLineage HTTP endpoint (e.g. Marquez ``/api/v1/lineage``), one by one or, with
    ``batch``, all in one request to ``/api/v1/lineage/batch``."""
    endpoint = url if url.rstrip("/").endswith("/lineage") else url.rstrip("/") + "/api/v1/lineage"
    if batch:
        endpoint = f"{endpoint.rstrip('/')}/batch"
    if not endpoint.startswith(("http://", "https://")):
        raise OpenLineageTransportError(f"Unsupported URL scheme: {endpoint}")
    headers = {"Content-Type": "application/json", "User-Agent": f"lineage-scanner/{__version__} (+{HOMEPAGE})"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    sent = 0
    bodies: list[tuple[int, Any]] = [(len(events), list(events))] if batch else [(1, event) for event in events]
    for count, body in bodies:
        request = urllib.request.Request(  # noqa: S310 - scheme validated above
            endpoint, data=json.dumps(body).encode(), headers=headers, method="POST"
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310
                if response.status >= 300:
                    raise OpenLineageTransportError(f"{endpoint} answered HTTP {response.status}")
        except urllib.error.URLError as error:
            raise OpenLineageTransportError(f"Cannot send event to {endpoint}: {error}") from error
        sent += count
    return sent


def _run_id(namespace: str, name: str) -> str:
    """Stable run id per job, so a task's ``parent`` facet points at its DAG's event."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"lineage-scanner:{namespace}::{name}"))
