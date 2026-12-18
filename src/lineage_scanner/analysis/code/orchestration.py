"""Workflows defined in Python code - Airflow DAGs, Dagster assets and jobs, Prefect flows, Alembic migrations -
as jobs.

Every framework is parsed into the same model: a :class:`Dag` (DAG, job, flow, asset group) of :class:`Task` s,
each covering source spans and declaring upstream tasks and input / output assets. :func:`attribute_tasks` then
moves the accesses and flows found in a file into the task whose code produced them - the innermost task span
containing their line, else the workflow, else the file - and records the declared assets. Jobs are named
``<workflow>.<task>`` with the workflow as parent, as the Airflow OpenLineage integration names them.
"""

from __future__ import annotations

import ast
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace

from lineage_scanner.domain.linkage import ModuleLinkage, SymbolicWrite
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    Confidence,
    Dataset,
    DatasetKind,
    ExtractionResult,
    Flow,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver

type Span = tuple[int, int]


@dataclass(frozen=True, slots=True)
class AssetRef:
    """A declared input / output: a URI or name (resolved like any dataset), or a name within ``namespace``.

    ``dataset`` names it outright when the framework says where the asset is stored (a Dagster IO manager);
    ``attributes`` are recorded on its access. ``variants`` are the deployments the reference holds in when the
    environment selects the storage (empty: every one), recorded as the attribute ``deployment`` - a task's inputs
    flow only into outputs of the same deployment.
    """

    value: str
    line: int
    namespace: str = ""
    dataset: Dataset | None = None
    attributes: tuple[tuple[str, str], ...] = ()
    variants: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Task:
    task_id: str
    spans: tuple[Span, ...]
    upstream: tuple[str, ...] = ()
    inlets: tuple[AssetRef, ...] = ()
    outlets: tuple[AssetRef, ...] = ()
    title: str = ""
    """What people call the task, where its code says (the message of a migration)."""


@dataclass(frozen=True, slots=True)
class Dag:
    """A workflow: an Airflow DAG, a Prefect flow, a Dagster job or asset group."""

    dag_id: str
    spans: tuple[Span, ...]
    tasks: tuple[Task, ...] = ()
    schedule: tuple[AssetRef, ...] = ()
    framework: str = "airflow"
    title: str = ""
    """What people call the workflow, where its framework says (``Database migrations``)."""


# ------------------------------------------------------------------- AST helpers
def dotted_name(node: ast.expr) -> str:
    """Dotted name of a callee / decorator (``airflow.models.DAG``, ``task.virtualenv``)."""
    if isinstance(node, ast.Call):
        return dotted_name(node.func)
    if isinstance(node, ast.Attribute):
        base = dotted_name(node.value)
        return f"{base}.{node.attr}" if base else node.attr
    return node.id if isinstance(node, ast.Name) else ""


def keyword(call: ast.Call, name: str) -> ast.expr | None:
    return next((k.value for k in call.keywords if k.arg == name), None)


def string(node: ast.expr | None) -> str:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""


def source_text(node: ast.AST, limit: int = 60) -> str:
    """The source of ``node``, shortened to ``limit`` characters (``?`` if it cannot be unparsed)."""
    try:
        text = ast.unparse(node)
    except (ValueError, RecursionError):
        return "?"
    return text if len(text) <= limit else text[: limit - 1] + "…"


def placeholder(node: ast.AST) -> str:
    """``{expression}``: what stands for a value not known statically in a name."""
    return "{" + source_text(node).replace("{", "").replace("}", "") + "}"


def span(node: ast.stmt | ast.expr) -> Span:
    return node.lineno, node.end_lineno or node.lineno


def decorated_span(function: ast.FunctionDef | ast.AsyncFunctionDef) -> Span:
    first = min([function.lineno, *(d.lineno for d in function.decorator_list)])
    return first, function.end_lineno or function.lineno


# ------------------------------------------------------------------- attribution
def attribute_tasks(
    result: ExtractionResult, dags: tuple[Dag, ...], job: Job, resolver: DatasetResolver
) -> ExtractionResult:
    """Move accesses and flows into their task's job; add declared inlets, outlets and schedules."""
    jobs: dict[str, Job] = {}
    spans: list[tuple[int, int, Job]] = []
    for dag in dags:
        dag_job = Job(job.namespace, dag.dag_id, job.language, path=result.path, title=dag.title)
        jobs[dag_job.name] = dag_job
        spans.extend((*span, dag_job) for span in dag.spans)
        for task in dag.tasks:
            task_job = Job(
                job.namespace, f"{dag.dag_id}.{task.task_id}", job.language, path=result.path, parent=dag.dag_id,
                upstream=tuple(f"{dag.dag_id}.{u}" for u in task.upstream), title=task.title,
            )  # fmt: skip
            jobs[task_job.name] = task_job
            spans.extend((*span, task_job) for span in task.spans)
    owners = _Owners(spans, job)
    accesses = [replace(a, job=owner) for a in result.accesses for owner in owners.of(a.location.line, a.job)]
    flows = [replace(f, job=owner) for f in result.flows for owner in owners.of(f.location.line, f.job)]
    for dag in dags:
        _declared(dag, jobs, result.path, resolver, accesses, flows)
    return replace(
        result,
        jobs=[*result.jobs, *jobs.values()],
        accesses=accesses,
        flows=flows,
        linkage=_relinked(result.linkage, owners),
    )


class _Owners:
    """Job(s) owning a line: the innermost task span, else the DAG, else the file's job."""

    def __init__(self, spans: list[tuple[int, int, Job]], file_job: Job) -> None:
        self._spans = spans
        self._file_job = file_job
        self._cache: dict[int, tuple[Job, ...]] = {}

    def of(self, line: int, current: Job) -> tuple[Job, ...]:
        if current != self._file_job:
            return (current,)
        if line not in self._cache:
            containing = [(end - start, owner) for start, end, owner in self._spans if start <= line <= end]
            if containing:
                narrowest = min(width for width, _ in containing)
                self._cache[line] = tuple(dict.fromkeys(o for w, o in containing if w == narrowest))
            else:
                self._cache[line] = (self._file_job,)
        return self._cache[line]


def _declared(
    dag: Dag, jobs: Mapping[str, Job], path: str, resolver: DatasetResolver, accesses: list[Access],
    flows: list[Flow],
) -> None:  # fmt: skip
    def access(ref: AssetRef, mode: AccessMode, owner: Job, detector: str) -> Access | None:
        dataset = ref.dataset or (
            Dataset(ref.namespace, ref.value, DatasetKind.TABLE) if ref.namespace else resolver.resolve(ref.value)
        )
        if dataset is None:
            return None
        attributes = {"dag": dag.dag_id, **dict(ref.attributes)}
        if ref.variants:
            attributes["deployment"] = ",".join(ref.variants)
        found = Access(dataset, mode, owner, SourceLocation(path, ref.line), f"{dag.framework}.{detector}",
                       Confidence.HIGH, ref.value, freeze_attributes(attributes))  # fmt: skip
        accesses.append(found)
        return found

    for ref in dag.schedule:
        access(ref, AccessMode.READ, jobs[dag.dag_id], "schedule")
    for task in dag.tasks:
        owner = jobs[f"{dag.dag_id}.{task.task_id}"]
        inputs = [(r, a) for r in task.inlets if (a := access(r, AccessMode.READ, owner, "inlet"))]
        outputs = [(r, a) for r in task.outlets if (a := access(r, AccessMode.WRITE, owner, "outlet"))]
        first: dict[str, tuple[AssetRef, Access]] = {}
        for ref, output in outputs:
            first.setdefault(output.dataset.id, (ref, output))
        same = _same_deployment([r for r, _ in inputs], [r for r, _ in outputs])
        for target_ref, output in first.values():
            flows.extend(
                Flow(i.dataset, output.dataset, owner, output.location, f"{dag.framework}.lineage", Confidence.MEDIUM)
                for source_ref, i in inputs
                if i.dataset != output.dataset and same(source_ref, target_ref)
            )


def _same_deployment(inputs: list[AssetRef], outputs: list[AssetRef]) -> Callable[[AssetRef, AssetRef], bool]:
    """Whether an input may flow into an output: their deployments meet, or are named apart (unrelated choices)."""
    read = {v for ref in inputs for v in ref.variants}
    written = {v for ref in outputs for v in ref.variants}

    def same(source: AssetRef, target: AssetRef) -> bool:
        if not source.variants or not target.variants or set(source.variants) & set(target.variants):
            return True
        return not (set(source.variants) & written) or not (set(target.variants) & read)

    return same


def _relinked(linkage: ModuleLinkage | None, owners: _Owners) -> ModuleLinkage | None:
    """Cross-module call sites and local writes inherit the task they run in."""
    if linkage is None:
        return None
    calls = tuple(replace(c, job=owners.of(c.location.line, c.job)[0]) for c in linkage.calls)
    functions = tuple(replace(f, writes=tuple(_relinked_write(w, owners) for w in f.writes)) for f in linkage.functions)
    return replace(linkage, calls=calls, functions=functions)


def _relinked_write(write: SymbolicWrite, owners: _Owners) -> SymbolicWrite:
    access = write.access
    return replace(write, access=replace(access, job=owners.of(access.location.line, access.job)[0]))


# ------------------------------------------------------------------- data passing
def passed_results(statements: list[ast.stmt], task_of: Callable[[ast.Call], str | None]) -> dict[str, set[str]]:
    """Tasks called in a workflow body and, for each, the tasks whose results it receives.

    Results flow through arguments (``load(transform(extract()))``), variables, containers, attribute access and
    method calls (``future.result()``), and ``wait_for=[...]``; ``task_of`` names the task a call runs, if any.
    """
    variables: dict[str, set[str]] = {}
    tasks: dict[str, set[str]] = {}

    def results(node: ast.expr | None) -> set[str]:
        if node is None:
            return set()
        if isinstance(node, ast.Name):
            return variables.get(node.id, set())
        if isinstance(node, ast.Call):
            inputs = set().union(*(results(argument) for argument in [*node.args, *(k.value for k in node.keywords)]))
            task = task_of(node)
            if task is not None:
                tasks.setdefault(task, set()).update(inputs - {task})
                return {task}
            return inputs | (results(node.func.value) if isinstance(node.func, ast.Attribute) else set())
        if isinstance(node, ast.List | ast.Tuple | ast.Set):
            return set().union(*(results(item) for item in node.elts))
        if isinstance(node, ast.Dict):
            return set().union(*(results(value) for value in node.values))
        if isinstance(node, ast.Attribute | ast.Subscript | ast.Starred | ast.Await):
            return results(node.value)
        return set()

    def bind(target: ast.expr, produced: set[str]) -> None:
        if isinstance(target, ast.Name):
            variables[target.id] = produced
        elif isinstance(target, ast.Tuple | ast.List):
            for element in target.elts:
                bind(element, produced)

    def visit(block: list[ast.stmt]) -> None:
        for statement in block:
            if isinstance(statement, ast.Assign):
                produced = results(statement.value)
                for target in statement.targets:
                    bind(target, produced)
            elif isinstance(statement, ast.AnnAssign | ast.AugAssign) and statement.value is not None:
                bind(statement.target, results(statement.value) | results(statement.target))
            elif isinstance(statement, ast.Expr | ast.Return):
                results(statement.value)
            elif isinstance(statement, ast.For | ast.AsyncFor):
                bind(statement.target, results(statement.iter))
                visit(statement.body)
            elif isinstance(statement, ast.If | ast.While):
                results(statement.test)
                visit(statement.body)
                visit(statement.orelse)
            elif isinstance(statement, ast.With | ast.AsyncWith):
                visit(statement.body)
            elif isinstance(statement, ast.Try):
                for block_ in (statement.body, *(h.body for h in statement.handlers), statement.orelse,
                               statement.finalbody):  # fmt: skip
                    visit(block_)

    visit(statements)
    return tasks


def decorator_of(function: ast.FunctionDef | ast.AsyncFunctionDef, *names: str) -> ast.expr | None:
    """The decorator of ``function`` whose (last) name is one of ``names``: ``@asset``, ``@dg.asset(...)``."""
    return next((d for d in function.decorator_list if dotted_name(d).rsplit(".", 1)[-1] in names), None)
