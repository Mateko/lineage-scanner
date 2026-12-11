"""Airflow DAG files: which task each data access belongs to, task dependencies and declared assets.

The Airflow OpenLineage provider names a task's job ``<dag_id>.<task_id>`` and the DAG run its parent; doing
the same statically lets lineage from the code meet the lineage Airflow emits at runtime. A task covers the
operator call that creates it (``task_id=``), the body of its ``python_callable`` and the body of a
``@task`` function; ``with TaskGroup("g")`` prefixes task ids with ``g.`` as Airflow does. Dependencies come
from ``>>`` / ``<<``, ``chain`` / ``cross_downstream``, ``set_upstream`` / ``set_downstream`` and TaskFlow
calls passing one task's result to another. ``inlets`` and ``outlets`` (Airflow assets / datasets, lineage
``File`` and ``Table`` entities) are a task's declared inputs and outputs, ``schedule=[Asset(...)]`` the DAG's.
"""

from __future__ import annotations

import ast
import itertools
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from typing import Final

from lineage_scanner.domain.linkage import ModuleLinkage, SymbolicWrite
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    Confidence,
    ExtractionResult,
    Flow,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver

_ASSETS: Final = ("Asset", "Dataset")
_TASK_GROUP: Final = "TaskGroup"
_GROUP: Final = "@group:"
type Span = tuple[int, int]


@dataclass(frozen=True, slots=True)
class AssetRef:
    value: str
    line: int


@dataclass(frozen=True, slots=True)
class Task:
    task_id: str
    spans: tuple[Span, ...]
    upstream: tuple[str, ...] = ()
    inlets: tuple[AssetRef, ...] = ()
    outlets: tuple[AssetRef, ...] = ()


@dataclass(frozen=True, slots=True)
class Dag:
    dag_id: str
    spans: tuple[Span, ...]
    tasks: tuple[Task, ...] = ()
    schedule: tuple[AssetRef, ...] = ()


# ------------------------------------------------------------------- parsing
def parse_dags(tree: ast.Module) -> tuple[Dag, ...]:
    """The DAGs a module defines (empty for modules that are not DAG files)."""
    return tuple(_Module(tree).dags())


def _name(node: ast.expr) -> str:
    """Dotted name of a callee / decorator (``airflow.models.DAG``, ``task.virtualenv``)."""
    if isinstance(node, ast.Call):
        return _name(node.func)
    if isinstance(node, ast.Attribute):
        base = _name(node.value)
        return f"{base}.{node.attr}" if base else node.attr
    return node.id if isinstance(node, ast.Name) else ""


def _keyword(call: ast.Call, name: str) -> ast.expr | None:
    return next((k.value for k in call.keywords if k.arg == name), None)


def _string(node: ast.expr | None) -> str:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""


def _span(node: ast.stmt | ast.expr) -> Span:
    return node.lineno, node.end_lineno or node.lineno


def _decorated(function: ast.FunctionDef | ast.AsyncFunctionDef) -> Span:
    first = min([function.lineno, *(d.lineno for d in function.decorator_list)])
    return first, function.end_lineno or function.lineno


@dataclass
class _TaskDraft:
    task_id: str
    spans: list[Span]
    inlets: list[AssetRef] = field(default_factory=list)
    outlets: list[AssetRef] = field(default_factory=list)
    upstream: set[str] = field(default_factory=set)


class _Module:
    def __init__(self, tree: ast.Module) -> None:
        self.tree = tree
        self.functions = {
            node.name: node for node in tree.body if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
        }
        self.assets: dict[str, list[AssetRef]] = {}
        for node in tree.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                found = list(self.asset_refs(node.value))
                if found:
                    self.assets[node.targets[0].id] = found

    # ------------------------------------------------------------ assets
    def asset_refs(self, node: ast.expr | None) -> Iterator[AssetRef]:
        if node is None:
            return
        if isinstance(node, ast.List | ast.Tuple | ast.Set):
            for item in node.elts:
                yield from self.asset_refs(item)
        elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr | ast.BitAnd):  # conditional schedules
            yield from self.asset_refs(node.left)
            yield from self.asset_refs(node.right)
        elif isinstance(node, ast.Name) and node.id in self.assets:
            yield from self.assets[node.id]
        elif isinstance(node, ast.Call):
            callee = _name(node.func).rsplit(".", 1)[-1]
            if callee in _ASSETS:
                value = _string(_keyword(node, "uri")) or _string(node.args[0] if node.args else None)
                value = value or _string(_keyword(node, "name"))
            elif callee == "File":
                value = _string(_keyword(node, "url")) or _string(node.args[0] if node.args else None)
            elif callee == "Table":
                parts = (_string(_keyword(node, "database")), _string(_keyword(node, "name")))
                value = ".".join(p for p in parts if p)
            else:
                value = ""
            if value:
                yield AssetRef(value, node.lineno)

    # -------------------------------------------------------------- DAGs
    def dags(self) -> Iterator[Dag]:
        """``dag = DAG(...)`` / ``with DAG(...)`` / ``with dag:`` blocks of one DAG id merge into one DAG."""
        variables: dict[str, str] = {}
        scopes: dict[str, _DagScope] = {}
        for node in self.tree.body:
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and _is_dag(node.value):
                dag_id = _dag_id(node.value)
                if dag_id:
                    scopes.setdefault(dag_id, _DagScope()).add(node, node.value)
                    variables.update((t.id, dag_id) for t in node.targets if isinstance(t, ast.Name))
            elif isinstance(node, ast.With | ast.AsyncWith):
                for item in node.items:
                    expression, dag_id, call = item.context_expr, "", None
                    if isinstance(expression, ast.Call) and _is_dag(expression):
                        dag_id, call = _dag_id(expression), expression
                    elif isinstance(expression, ast.Name):
                        dag_id = variables.get(expression.id, "")
                    if dag_id:
                        scopes.setdefault(dag_id, _DagScope()).add(node, call, node.body)
                        if isinstance(item.optional_vars, ast.Name):
                            variables[item.optional_vars.id] = dag_id
            elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                yield from self._decorated_dag(node)
        for dag_id, scope in scopes.items():
            yield self._dag(dag_id, scope, {name for name, value in variables.items() if value == dag_id})

    def _decorated_dag(self, function: ast.FunctionDef | ast.AsyncFunctionDef) -> Iterator[Dag]:
        for decorator in function.decorator_list:
            kind = _name(decorator).rsplit(".", 1)[-1]
            call = decorator if isinstance(decorator, ast.Call) else None
            if kind == "dag":
                dag_id = _string(_keyword(call, "dag_id")) if call else ""
                definition = _DagScope()
                definition.add(function, call, function.body)
                yield self._dag(dag_id or function.name, definition, set())
            elif kind == "asset":  # Airflow 3: one DAG with one task that updates the asset
                value = (_string(_keyword(call, "uri")) or _string(_keyword(call, "name"))) if call else ""
                outlet = AssetRef(value or function.name, function.lineno)
                schedule = tuple(self.asset_refs(_keyword(call, "schedule"))) if call else ()
                task = Task(function.name, (_decorated(function),), outlets=(outlet,))
                yield Dag(function.name, (_decorated(function),), (task,), schedule)
            else:
                continue
            return

    def _dag(self, dag_id: str, definition: _DagScope, variables: set[str]) -> Dag:
        schedule = tuple(
            ref
            for call in definition.calls
            for ref in self.asset_refs(_keyword(call, "schedule") or _keyword(call, "schedule_interval"))
        )
        scope = _Scope(self, variables)
        for statement in definition.body:
            scope.statement(statement, prefix="")
        if variables:  # operators attached with `dag=dag` outside a `with` block
            for statement in self.tree.body:
                if all(statement is not owner for owner in definition.owners):
                    scope.statement(statement, prefix="", attached_only=True)
        tasks = tuple(
            Task(t.task_id, tuple(t.spans), tuple(sorted(t.upstream)), tuple(t.inlets), tuple(t.outlets))
            for t in scope.finish().values()
        )
        spans = tuple(
            _decorated(o) if isinstance(o, ast.FunctionDef | ast.AsyncFunctionDef) else _span(o)
            for o in definition.owners
        )
        return Dag(dag_id, spans, tasks, schedule)


@dataclass
class _DagScope:
    """Where one DAG is defined: module statements owning it, their bodies and the ``DAG(...)`` calls."""

    owners: list[ast.stmt] = field(default_factory=list)
    calls: list[ast.Call] = field(default_factory=list)
    body: list[ast.stmt] = field(default_factory=list)

    def add(self, owner: ast.stmt, call: ast.Call | None, body: Iterable[ast.stmt] = ()) -> None:
        self.owners.append(owner)
        self.calls.extend([call] if call is not None else [])
        self.body.extend(body)


def _is_dag(call: ast.Call) -> bool:
    return _name(call.func).rsplit(".", 1)[-1] == "DAG"


def _dag_id(call: ast.Call) -> str:
    return _string(_keyword(call, "dag_id")) or _string(call.args[0] if call.args else None)


class _Scope:
    """Tasks and dependencies of one DAG body."""

    def __init__(self, module: _Module, dag_variables: set[str]) -> None:
        self.module = module
        self.dag_variables = dag_variables
        self.tasks: dict[str, _TaskDraft] = {}
        self.variables: dict[str, list[str]] = {}
        self._calls: dict[int, list[str]] = {}
        self._local_functions: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {}
        self.groups: dict[str, list[str]] = {}
        self._edges: list[tuple[str, str]] = []

    # ---------------------------------------------------------- statements
    def statement(self, node: ast.stmt, prefix: str, attached_only: bool = False) -> None:
        """Collect tasks, variables and dependencies of one statement of the DAG body.

        ``attached_only``: a module-level statement outside the DAG body - only operators created with
        ``dag=<this DAG>`` and statements using their variables belong to the DAG.
        """
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            if not attached_only:
                self._local_functions[node.name] = node
            return
        if isinstance(node, ast.With | ast.AsyncWith) and not attached_only:
            group = next((g for g in (self._group(i.context_expr) for i in node.items) if g), "")
            before = set(self.tasks)
            for child in node.body:
                self.statement(child, f"{prefix}{group}." if group else prefix)
            if group:  # `with TaskGroup("load") as load:` - `load` stands for the group in dependencies
                marker = f"{_GROUP}{prefix}{group}"
                self.groups[marker] = [t for t in self.tasks if t not in before]
                for item in node.items:
                    if isinstance(item.optional_vars, ast.Name):
                        self.variables[item.optional_vars.id] = [marker]
            return
        nodes = list(ast.walk(node))
        calls = [n for n in nodes if isinstance(n, ast.Call)]
        if (
            attached_only
            and not any(self._attached(c) for c in calls)
            and not any(isinstance(n, ast.Name) and n.id in self.variables for n in nodes)
        ):
            return
        for call in calls:
            if not attached_only or self._attached(call):
                self.task_of(call, prefix)
        if isinstance(node, ast.Assign):
            produced = self.evaluate(node.value, prefix)
            for target in node.targets:
                if isinstance(target, ast.Name) and produced:
                    self.variables[target.id] = produced
        for inner in nodes:
            if isinstance(inner, ast.BinOp) and isinstance(inner.op, ast.RShift | ast.LShift):
                self.evaluate(inner, prefix)
            elif isinstance(inner, ast.Call):
                self._dependency_call(inner, prefix)

    def _group(self, expression: ast.expr) -> str:
        if isinstance(expression, ast.Call) and _name(expression.func).rsplit(".", 1)[-1] == _TASK_GROUP:
            return _string(_keyword(expression, "group_id")) or _string(expression.args[0] if expression.args else None)
        return ""

    def _attached(self, call: ast.Call) -> bool:
        target = _keyword(call, "dag")
        return isinstance(target, ast.Name) and target.id in self.dag_variables

    # ---------------------------------------------------------------- tasks
    def task_of(self, call: ast.Call, prefix: str) -> list[str]:
        """Task ids a call creates (operators, TaskFlow invocations) - memoised per call node."""
        if id(call) in self._calls:
            return self._calls[id(call)]
        created: list[str] = []
        task_id = _string(_keyword(call, "task_id"))
        if task_id and not self._is_override(call):
            draft = self._draft(prefix + task_id, _span(call))
            draft.inlets.extend(self.module.asset_refs(_keyword(call, "inlets")))
            draft.outlets.extend(self.module.asset_refs(_keyword(call, "outlets")))
            callable_ = _keyword(call, "python_callable")
            if isinstance(callable_, ast.Name):
                function = self._local_functions.get(callable_.id) or self.module.functions.get(callable_.id)
                if function is not None:
                    draft.spans.append(_decorated(function))
            created.append(draft.task_id)
        else:
            function, override = self._taskflow(call)
            if function is not None:
                decorator = _task_decorator(function)
                name = (_string(_keyword(override, "task_id")) if override else "") or (
                    _string(_keyword(decorator, "task_id")) if isinstance(decorator, ast.Call) else ""
                )
                draft = self._draft(prefix + (name or function.name), _decorated(function))
                if isinstance(decorator, ast.Call):
                    draft.inlets.extend(self.module.asset_refs(_keyword(decorator, "inlets")))
                    draft.outlets.extend(self.module.asset_refs(_keyword(decorator, "outlets")))
                created.append(draft.task_id)
                for argument in [*call.args, *(k.value for k in call.keywords)]:
                    for upstream in self.evaluate(argument, prefix):
                        draft.upstream.add(upstream)
        self._calls[id(call)] = created
        return created

    @staticmethod
    def _is_override(call: ast.Call) -> bool:
        return isinstance(call.func, ast.Attribute) and call.func.attr in {"override", "partial"}

    def _taskflow(self, call: ast.Call) -> tuple[ast.FunctionDef | ast.AsyncFunctionDef | None, ast.Call | None]:
        """TaskFlow calls: ``f()``, ``f.override(task_id=...)()``, ``f.expand(...)``, ``f.partial(...).expand``."""
        func, override = call.func, None
        if isinstance(func, ast.Call) and isinstance(func.func, ast.Attribute) and func.func.attr == "override":
            override, func = func, func.func.value
        elif isinstance(func, ast.Attribute) and func.attr in {"expand", "expand_kwargs"}:
            func = func.value
            if isinstance(func, ast.Call) and isinstance(func.func, ast.Attribute) and func.func.attr == "partial":
                func = func.func.value
        if not isinstance(func, ast.Name):
            return None, None
        function = self._local_functions.get(func.id) or self.module.functions.get(func.id)
        return (function, override) if function is not None and _task_decorator(function) is not None else (None, None)

    def _draft(self, task_id: str, span: Span) -> _TaskDraft:
        draft = self.tasks.get(task_id)
        if draft is None:
            draft = self.tasks[task_id] = _TaskDraft(task_id, [span])
        elif span not in draft.spans:
            draft.spans.append(span)
        return draft

    # --------------------------------------------------------- dependencies
    def evaluate(self, node: ast.expr, prefix: str) -> list[str]:
        """Task ids an expression stands for; records ``>>`` / ``<<`` edges on the way."""
        if isinstance(node, ast.Name):
            return self.variables.get(node.id, [])
        if isinstance(node, ast.List | ast.Tuple):
            return [task for item in node.elts for task in self.evaluate(item, prefix)]
        if isinstance(node, ast.Call):
            return self.task_of(node, prefix)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift | ast.LShift):
            left, right = self.evaluate(node.left, prefix), self.evaluate(node.right, prefix)
            upstream, downstream = (left, right) if isinstance(node.op, ast.RShift) else (right, left)
            self._link(upstream, downstream)
            return right  # `a >> b` and `a << b` both return `b`
        return []

    def _dependency_call(self, call: ast.Call, prefix: str) -> None:
        name = _name(call.func).rsplit(".", 1)[-1]
        if name == "chain":
            groups = [self.evaluate(argument, prefix) for argument in call.args]
            for upstream, downstream in itertools.pairwise(groups):
                pairs = len(upstream) == len(downstream) > 1
                if pairs:
                    for a, b in zip(upstream, downstream, strict=True):
                        self._link([a], [b])
                else:
                    self._link(upstream, downstream)
        elif name == "cross_downstream" and len(call.args) == 2:
            self._link(self.evaluate(call.args[0], prefix), self.evaluate(call.args[1], prefix))
        elif name in {"set_downstream", "set_upstream"} and isinstance(call.func, ast.Attribute) and call.args:
            owner, other = self.evaluate(call.func.value, prefix), self.evaluate(call.args[0], prefix)
            self._link(*((owner, other) if name == "set_downstream" else (other, owner)))

    def _link(self, upstream: Iterable[str], downstream: Iterable[str]) -> None:
        targets = list(downstream)
        self._edges.extend((u, d) for u in upstream for d in targets if u != d)

    def finish(self) -> dict[str, _TaskDraft]:
        """Resolve recorded edges; a task group stands for its first tasks downstream, its last ones upstream."""
        plain = [(u, d) for u, d in self._edges if not u.startswith(_GROUP) and not d.startswith(_GROUP)]
        for upstream, downstream in plain:
            if downstream in self.tasks:
                self.tasks[downstream].upstream.add(upstream)
        for upstream, downstream in self._edges:
            for u in self._members(upstream, last=True):
                for d in self._members(downstream, last=False):
                    if d in self.tasks and u != d:
                        self.tasks[d].upstream.add(u)
        return self.tasks

    def _members(self, task: str, *, last: bool) -> list[str]:
        members = self.groups.get(task)
        if members is None:
            return [task]
        inside = set(members)
        if last:
            feeding = {u for m in members for u in self.tasks[m].upstream if u in inside}
            return [m for m in members if m not in feeding]
        return [m for m in members if not (self.tasks[m].upstream & inside)]


def _task_decorator(function: ast.FunctionDef | ast.AsyncFunctionDef) -> ast.expr | None:
    """The ``@task`` / ``@task.<flavour>(...)`` decorator of a TaskFlow function."""
    return next((d for d in function.decorator_list if _name(d).split(".", 1)[0] == "task"), None)


# -------------------------------------------------------------- attribution
def attribute_tasks(
    result: ExtractionResult, dags: tuple[Dag, ...], job: Job, resolver: DatasetResolver
) -> ExtractionResult:
    """Move accesses and flows into their task's job; add declared inlets, outlets and schedules."""
    jobs: dict[str, Job] = {}
    spans: list[tuple[int, int, Job]] = []
    for dag in dags:
        dag_job = Job(job.namespace, dag.dag_id, job.language, path=result.path)
        jobs[dag_job.name] = dag_job
        spans.extend((*span, dag_job) for span in dag.spans)
        for task in dag.tasks:
            task_job = Job(
                job.namespace, f"{dag.dag_id}.{task.task_id}", job.language, path=result.path, parent=dag.dag_id,
                upstream=tuple(f"{dag.dag_id}.{u}" for u in task.upstream),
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
        dataset = resolver.resolve(ref.value)
        if dataset is None:
            return None
        found = Access(dataset, mode, owner, SourceLocation(path, ref.line), detector, Confidence.HIGH, ref.value,
                       freeze_attributes({"dag": dag.dag_id}))  # fmt: skip
        accesses.append(found)
        return found

    for ref in dag.schedule:
        access(ref, AccessMode.READ, jobs[dag.dag_id], "airflow.schedule")
    for task in dag.tasks:
        owner = jobs[f"{dag.dag_id}.{task.task_id}"]
        inputs = [a for a in (access(r, AccessMode.READ, owner, "airflow.inlet") for r in task.inlets) if a]
        outputs = [a for a in (access(r, AccessMode.WRITE, owner, "airflow.outlet") for r in task.outlets) if a]
        grouped: dict[str, list[Access]] = defaultdict(list)
        for output in outputs:
            grouped[output.dataset.id].append(output)
        for output in (group[0] for group in grouped.values()):
            flows.extend(
                Flow(i.dataset, output.dataset, owner, output.location, "airflow.lineage", Confidence.MEDIUM)
                for i in inputs
                if i.dataset != output.dataset
            )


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
