"""Taint-based flow inference over a :class:`CodeModel`.

Every dataset read taints the value it produces; taint propagates through
assignments, call arguments, receivers and (for Python) function returns and
parameters via function summaries computed to a fixpoint. When a write call is
reached, the taint flowing into it identifies the datasets it was derived from:

.. code-block:: python

    prices = pd.read_csv("prices.csv")  # prices <- {prices.csv}
    fx = load_fx()  # fx     <- summary(load_fx).returns
    out = prices.merge(fx).dropna()  # out    <- {prices.csv, fx.parquet}
    out.to_parquet("s3://lake/px.parquet")  # flows  -> px.parquet

The analysis is flow-sensitive within a scope (straight-line, re-assignment
overwrites) and deliberately ignores branches - it is a heuristic, which is
why the resulting flows carry a confidence score.

Given a :class:`LinkContext`, what a single file cannot know stays symbolic
and is exported as a :class:`~lineage_scanner.analysis.code.linkage.ModuleLinkage`:
calls to functions of other project modules (:class:`CallRef`), accesses whose
dataset is named by a parameter (:class:`AccessRef`) and writes depending on
either. The cross-module linker resolves them once every module is known.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final

from lineage_scanner.analysis.code.model import (
    MODULE_SCOPE,
    Argument,
    Assignment,
    CallSite,
    CodeModel,
    Event,
    FunctionDef,
    Return,
)
from lineage_scanner.domain.linkage import (
    AccessRef,
    CallRef,
    FunctionSummary,
    LinkArgument,
    LinkCall,
    ModuleLinkage,
    ParamRef,
    Symbol,
    SymbolicWrite,
    TemplateAccess,
    carries,
)
from lineage_scanner.domain.models import Access, Confidence, Dataset, DatasetKind, Flow, Job, SourceLocation

DATAFLOW_DETECTOR: Final = "dataflow"
_MAX_ITERATIONS: Final = 5
_COLLECTS: Final = frozenset({"append", "extend", "add", "insert", "update", "setdefault", "appendleft", "push"})
"""Methods that put their arguments into the collection they are called on (``rows.append(row)``)."""


@dataclass(frozen=True, slots=True)
class _Param:
    scope: str
    name: str


type _Item = Dataset | _Param | CallRef | AccessRef
type _Taint = frozenset[_Item]
_EMPTY: Final[_Taint] = frozenset()


@dataclass(frozen=True, slots=True)
class LinkContext:
    """What a module needs to export a linkage summary."""

    module: str
    job: Job
    path: str
    resolve: Callable[[str], str | None]
    """Qualified callee -> fully qualified name of a project function, ``None`` for anything else."""
    templates: Mapping[int, Sequence[TemplateAccess]] = field(default_factory=dict)
    """Parameterised accesses by call id."""
    covered: frozenset[Access] = frozenset()
    """Accesses represented by a template: their placeholder dataset is not worth linking on its own."""


@dataclass(frozen=True, slots=True)
class Handler:
    """A function that answers the requests of an endpoint: it is given them, and returns their responses."""

    endpoint: Dataset
    inputs: frozenset[str] = frozenset()
    """The parameters that carry the request."""
    response: Access | None = None
    """Writing what the function returns to the endpoint (``None``: it only acknowledges a change)."""


@dataclass(frozen=True, slots=True)
class ApplicationContext:
    """What a module of an application does besides calling functions (see :mod:`~.orm`, :mod:`~.application`)."""

    handlers: Mapping[str, Sequence[Handler]] = field(default_factory=dict)
    """By scope; a function may handle several endpoints."""
    assignments: Mapping[int, Sequence[Access]] = field(default_factory=dict)
    """Writes by assignment (``user.name = ...``), by event id."""
    queries: Mapping[int, int | str | None] = field(default_factory=dict)
    """Calls that build a query -> the call or name they extend: their arguments choose rows."""
    replies: Mapping[int, Sequence[Access]] = field(default_factory=dict)
    """Calls a handler answers with (Express's ``res.json(rows)``) -> writing it to the endpoints it serves."""


@dataclass(frozen=True, slots=True)
class DataflowResult:
    flows: list[Flow]
    linkage: ModuleLinkage | None = None


@dataclass(slots=True)
class _Summary:
    returns: set[_Item] = field(default_factory=set)
    writes: dict[tuple[Access, frozenset[_Item]], None] = field(default_factory=dict)
    template_writes: dict[tuple[Access, frozenset[_Item], str], None] = field(default_factory=dict)

    def snapshot(self) -> tuple[frozenset[_Item], frozenset[object], frozenset[object]]:
        return frozenset(self.returns), frozenset(self.writes), frozenset(self.template_writes)


@dataclass(frozen=True, slots=True)
class _RecordedCall:
    call: CallSite
    target: str
    scope: str
    taints: tuple[_Taint, ...]


@dataclass(slots=True)
class _ScopeState:
    variables: dict[str, _Taint] = field(default_factory=dict)
    calls: dict[int, _Taint] = field(default_factory=dict)


class DataflowAnalyzer:
    """Computes dataset -> dataset flows from accesses attached to call sites."""

    def infer(self, model: CodeModel, call_accesses: Mapping[int, list[Access]]) -> list[Flow]:
        return _Run(model, call_accesses, None).execute().flows

    def analyze(
        self,
        model: CodeModel,
        call_accesses: Mapping[int, list[Access]],
        link: LinkContext | None,
        application: ApplicationContext | None = None,
    ) -> DataflowResult:
        """Flows plus, with a ``link`` context, the module's linkage summary."""
        return _Run(model, call_accesses, link, application).execute()


class _Run:
    def __init__(
        self,
        model: CodeModel,
        call_accesses: Mapping[int, list[Access]],
        link: LinkContext | None,
        application: ApplicationContext | None = None,
    ) -> None:
        self._accesses = call_accesses
        self._application = application or ApplicationContext()
        self._link = link
        self._functions: dict[str, FunctionDef] = {f.scope: f for f in model.functions}
        self._by_name: dict[str, str] = {f.name: f.scope for f in model.functions if f.class_name is None}
        self._events: dict[str, list[Event]] = defaultdict(list)
        for event in model.events():
            self._events[event.scope].append(event)
        self._order = [MODULE_SCOPE, *(s for s in self._events if s != MODULE_SCOPE)]
        self._summaries: dict[str, _Summary] = {scope: _Summary() for scope in (MODULE_SCOPE, *self._functions)}
        self._templates: Mapping[int, Sequence[TemplateAccess]] = link.templates if link else {}
        self._covered: frozenset[Access] = link.covered if link else frozenset()
        self._placeholders = frozenset(access.dataset for access in self._covered)
        self._scope_templates: dict[str, list[TemplateAccess]] = defaultdict(list)
        if link is not None:
            for templates in link.templates.values():
                for template in templates:
                    self._scope_templates[_local_scope(template.function, link)].append(template)
        self._class_vars: dict[str, dict[str, _Taint]] = defaultdict(dict)
        self._module = _ScopeState()
        self._flows: dict[tuple[str, str, str, int], Flow] = {}
        self._recorded: dict[str, _RecordedCall] = {}
        self._targets: dict[int, str] = {}
        self._relevant: frozenset[str] = frozenset()
        if link is not None:
            self._targets = {c.id: t for c in model.calls if (t := self._link_target(c, link)) is not None}
            self._relevant = self._relevant_scopes(model)

    def execute(self) -> DataflowResult:
        for _ in range(_MAX_ITERATIONS):
            before = {scope: summary.snapshot() for scope, summary in self._summaries.items()}
            self._flows.clear()
            self._recorded.clear()
            self._module = _ScopeState()
            for scope in self._order:
                self._run_scope(scope)
            after = {scope: summary.snapshot() for scope, summary in self._summaries.items()}
            if before == after:
                break
        return DataflowResult(list(self._flows.values()), self._linkage())

    # ---------------------------------------------------------------- scope
    def _run_scope(self, scope: str) -> None:
        state = self._module if scope == MODULE_SCOPE else _ScopeState()
        function = self._functions.get(scope)
        if function is not None:
            for param in function.params:
                state.variables[param] = frozenset({_Param(scope, param)})
        handlers = self._application.handlers.get(scope, ())
        served = frozenset(handler.endpoint for handler in handlers)  # a request is answered by its own response
        for handler in handlers:
            for name in handler.inputs:
                state.variables[name] = state.variables.get(name, _EMPTY) | {handler.endpoint}
        for event in self._events.get(scope, []):
            if isinstance(event, CallSite):
                self._on_call(event, scope, state, function)
            elif isinstance(event, Assignment):
                taint = self._taint(event.names, event.inputs, state, function)
                for write in self._application.assignments.get(event.id, ()):
                    self._record_write(write, taint - {write.dataset}, scope)
                for target in event.targets:
                    self._assign(target, taint, state, function)
            elif isinstance(event, Return) and function is not None:
                returned = self._taint(event.names, event.inputs, state, function)
                self._summaries[scope].returns |= returned
                for handler in handlers:
                    if handler.response is not None:
                        self._record_write(handler.response, returned - served, scope)

    def _on_call(self, call: CallSite, scope: str, state: _ScopeState, function: FunctionDef | None) -> None:
        if call.id in self._application.queries:
            state.calls[call.id] = self._query_taint(call, state, function)
            return
        incoming = self._taint(call.names, call.inputs, state, function)
        served = frozenset(handler.endpoint for handler in self._application.handlers.get(scope, ()))
        for reply in self._application.replies.get(call.id, ()):
            self._record_write(reply, incoming - served, scope)
        callee_scope = self._resolve_local(call, function)
        if callee_scope is not None and callee_scope != scope:
            state.calls[call.id] = self._apply_summary(callee_scope, call, scope, state, function)
            return
        accesses = self._accesses.get(call.id, [])
        templates = self._templates.get(call.id, ())
        reads: set[_Item] = {a.dataset for a in accesses if a.mode.reads}
        reads |= {AccessRef(t.id) for t in templates if t.reads}
        for write in (a for a in accesses if a.mode.writes):
            self._record_write(write, incoming - {write.dataset}, scope, symbolic=write not in self._covered)
        summary = self._summaries.get(scope)
        for template in templates:
            if template.writes and summary is not None:
                dependencies = incoming - {access.dataset for access in template.accesses}
                summary.template_writes.setdefault((template.access, dependencies, template.id), None)
        target = self._targets.get(call.id)
        if target is not None:
            self._record_call(call, target, scope, state, function)
            reads.add(CallRef(self._call_key(call)))
        state.calls[call.id] = incoming | frozenset(reads)
        if call.via_attribute and not accesses and call.callee.rpartition(".")[2] in _COLLECTS:
            self._collect(call, state, function)

    def _collect(self, call: CallSite, state: _ScopeState, function: FunctionDef | None) -> None:
        """A collection holds what is put into it. Only one the scope builds: not a parameter or a module's."""
        passed = {name for argument in call.arguments for name in argument.names}
        added = frozenset(i for a in call.arguments for i in self._argument_taint(a, state, function))
        parameters = function.params if function is not None else ()
        for name in call.names - passed:
            if added and name in state.variables and name not in parameters:
                state.variables[name] |= added

    def _query_taint(self, call: CallSite, state: _ScopeState, function: FunctionDef | None) -> _Taint:
        """A query is derived from the rows it selects; what chooses them (``filter(User.id == user_id)``) says
        which - of it, the request stays: the rows a handler deletes are those its endpoint names."""
        source = self._application.queries[call.id]
        chosen = frozenset(
            item
            for argument in call.arguments
            for item in self._argument_taint(argument, state, function)
            if isinstance(item, _Param) or (isinstance(item, Dataset) and item.kind is DatasetKind.API)
        )
        if source is None:
            return chosen | {a.dataset for a in self._accesses.get(call.id, ()) if a.mode.reads}
        before = state.calls.get(source, _EMPTY) if isinstance(source, int) else self._lookup(source, state, function)
        return before | chosen

    def _link_target(self, call: CallSite, link: LinkContext) -> str | None:
        """Fully qualified project function a call targets, unless it is resolved locally."""
        if not call.qualified:
            return None
        name = call.callee.replace("()", "")
        if name in self._functions:  # method of a local class called on an instance
            return f"{link.module}.{name}"
        return link.resolve(name)

    def _relevant_scopes(self, model: CodeModel) -> frozenset[str]:
        """Scopes whose calls matter to the linker: they (transitively) call project code of other modules or
        hold parameterised accesses. Local calls into any other scope are fully handled here."""
        relevant = {c.scope for c in model.calls if c.id in self._targets or c.id in self._templates}
        callers: dict[str, set[str]] = defaultdict(set)
        for call in model.calls:
            callee = self._resolve_local(call, self._functions.get(call.scope))
            if callee is not None:
                callers[callee].add(call.scope)
        pending = list(relevant)
        while pending:
            for caller in callers.get(pending.pop(), ()):
                if caller not in relevant:
                    relevant.add(caller)
                    pending.append(caller)
        return frozenset(relevant)

    def _apply_summary(
        self, callee_scope: str, call: CallSite, scope: str, state: _ScopeState, function: FunctionDef | None
    ) -> _Taint:
        summary = self._summaries[callee_scope]
        binding = self._bind(self._functions[callee_scope], call, state, function)
        key = self._call_key(call)
        for write, dependencies in list(summary.writes):
            self._record_write(write, _instantiate(dependencies, callee_scope, binding, key), scope)
        if self._link is not None and callee_scope in self._relevant:
            target = f"{self._link.module}.{callee_scope}"
            self._record_call(call, target, scope, state, function)
        return _instantiate(summary.returns, callee_scope, binding, key)

    def _record_write(self, write: Access, dependencies: Iterable[_Item], scope: str, *, symbolic: bool = True) -> None:
        unresolved: set[_Item] = set()
        for item in dependencies:
            if not isinstance(item, Dataset):
                unresolved.add(item)
                continue
            if item.id == write.dataset.id or not carries(item, write):
                continue
            key = (item.id, write.dataset.id, write.job.id, write.location.line)
            self._flows.setdefault(
                key,
                Flow(
                    source=item,
                    target=write.dataset,
                    job=write.job,
                    location=write.location,
                    detector=DATAFLOW_DETECTOR,
                    confidence=min(write.confidence, Confidence.HIGH),
                    scope=scope,
                ),
            )
        if unresolved and symbolic and scope in self._summaries:
            self._summaries[scope].writes.setdefault((write, frozenset(unresolved)), None)

    def _record_call(
        self,
        call: CallSite,
        target: str,
        scope: str,
        state: _ScopeState,
        function: FunctionDef | None,
    ) -> None:
        """Remember a call for the linkage; its argument taint is exported once the fixpoint is reached."""
        taints = tuple(self._argument_taint(argument, state, function) for argument in call.arguments)
        self._recorded[self._call_key(call)] = _RecordedCall(call, target, scope, taints)

    # ------------------------------------------------------------ linkage
    def _linkage(self) -> ModuleLinkage | None:
        if self._link is None:
            return None
        calls = tuple(self._link_call(key, recorded) for key, recorded in self._recorded.items())
        functions: list[FunctionSummary] = []
        callers = {call.caller for call in calls}
        for scope, summary in self._summaries.items():
            function = self._functions.get(scope)
            name = f"{self._link.module}.{scope}"
            exported = FunctionSummary(
                name=name,
                params=function.params if function is not None else (),
                is_method=function.is_method if function is not None else False,
                returns=self._export(summary.returns) if function is not None else frozenset(),
                writes=(
                    *(SymbolicWrite(w, self._export(d)) for w, d in summary.writes),
                    *(SymbolicWrite(w, self._export(d), t) for w, d, t in summary.template_writes),
                ),
                templates=tuple(self._scope_templates.get(scope, ())),
            )
            # A result derived from parameters only adds nothing: call results already carry their arguments' taint.
            informative = any(not isinstance(item, ParamRef) for item in exported.returns)
            if informative or exported.writes or exported.templates or name in callers:
                functions.append(exported)
        return ModuleLinkage(self._link.module, tuple(functions), calls)

    def _link_call(self, key: str, recorded: _RecordedCall) -> LinkCall:
        assert self._link is not None
        call, function = recorded.call, self._functions.get(recorded.scope)
        params = set(function.params) if function is not None else set()
        arguments = tuple(
            LinkArgument(
                position=argument.position,
                keyword=argument.keyword,
                taint=self._export(taint),
                value=argument.value,
                parameter=argument.expression.strip() if argument.expression.strip() in params else None,
            )
            for argument, taint in zip(call.arguments, recorded.taints, strict=True)
        )
        return LinkCall(
            key=key,
            caller=f"{self._link.module}.{recorded.scope}",
            target=recorded.target,
            arguments=arguments,
            job=self._link.job,
            location=SourceLocation(self._link.path, call.line, call.column),
            bound=call.via_attribute and ("()" in call.callee or call.callee.startswith(("self.", "cls."))),
        )

    def _export(self, items: Iterable[_Item]) -> frozenset[Symbol]:
        assert self._link is not None
        module = self._link.module
        return frozenset(
            ParamRef(f"{module}.{item.scope}", item.name) if isinstance(item, _Param) else item
            for item in items
            if item not in self._placeholders  # represented by their template (an ``AccessRef``)
        )

    def _call_key(self, call: CallSite) -> str:
        return f"{self._link.module if self._link else ''}:{call.id}"

    # ------------------------------------------------------------- helpers
    def _taint(
        self, names: Iterable[str], inputs: Iterable[int], state: _ScopeState, function: FunctionDef | None
    ) -> _Taint:
        items: set[_Item] = set()
        for call_id in inputs:
            items |= state.calls.get(call_id, _EMPTY)
        for name in names:
            items |= self._lookup(name, state, function)
        return frozenset(items)

    def _lookup(self, name: str, state: _ScopeState, function: FunctionDef | None) -> _Taint:
        if name in state.variables:
            return state.variables[name]
        if name.startswith("self.") and function is not None and function.class_name:
            return self._class_vars[function.class_name].get(name, _EMPTY)
        return self._module.variables.get(name, _EMPTY)

    def _assign(self, target: str, taint: _Taint, state: _ScopeState, function: FunctionDef | None) -> None:
        if target.startswith("self.") and function is not None and function.class_name:
            self._class_vars[function.class_name][target] = taint
            return
        state.variables[target] = taint

    def _resolve_local(self, call: CallSite, function: FunctionDef | None) -> str | None:
        callee = call.callee
        if not call.via_attribute:
            return self._by_name.get(callee)
        if callee.startswith(("self.", "cls.")) and function is not None and function.class_name:
            candidate = f"{function.class_name}.{callee.split('.', 1)[1]}"
            return candidate if candidate in self._functions else None
        return None

    def _bind(
        self, target: FunctionDef, call: CallSite, state: _ScopeState, function: FunctionDef | None
    ) -> dict[str, _Taint]:
        offset = 1 if target.is_method and call.via_attribute else 0
        binding: dict[str, _Taint] = {}
        for argument in call.arguments:
            taint = self._argument_taint(argument, state, function)
            if argument.keyword:
                binding[argument.keyword] = taint
            elif argument.position is not None and argument.position + offset < len(target.params):
                binding[target.params[argument.position + offset]] = taint
        return binding

    def _argument_taint(self, argument: Argument, state: _ScopeState, function: FunctionDef | None) -> _Taint:
        return self._taint(argument.names, argument.inputs, state, function)


def _instantiate(items: Iterable[_Item], scope: str, binding: Mapping[str, _Taint], call: str) -> _Taint:
    """Bind a local callee's summary to a call: parameters to argument taint, parameterised reads via the call."""
    result: set[_Item] = set()
    for item in items:
        if isinstance(item, _Param) and item.scope == scope:
            result |= binding.get(item.name, _EMPTY)
        elif isinstance(item, AccessRef):
            result.add(AccessRef(item.template, (*item.calls, call)))
        else:
            result.add(item)
    return frozenset(result)


def _local_scope(function: str, link: LinkContext) -> str:
    prefix = f"{link.module}."
    return function[len(prefix) :] if function.startswith(prefix) else function
