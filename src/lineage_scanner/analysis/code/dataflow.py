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
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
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
from lineage_scanner.domain.models import Access, Confidence, Dataset, Flow

DATAFLOW_DETECTOR: Final = "dataflow"
_MAX_ITERATIONS: Final = 5


@dataclass(frozen=True, slots=True)
class _Param:
    scope: str
    name: str


type _Item = Dataset | _Param
type _Taint = frozenset[_Item]
_EMPTY: Final[_Taint] = frozenset()


@dataclass(slots=True)
class _Summary:
    returns: set[_Item] = field(default_factory=set)
    writes: dict[tuple[Access, frozenset[_Item]], None] = field(default_factory=dict)

    def snapshot(self) -> tuple[frozenset[_Item], frozenset[tuple[Access, frozenset[_Item]]]]:
        return frozenset(self.returns), frozenset(self.writes)


@dataclass(slots=True)
class _ScopeState:
    variables: dict[str, _Taint] = field(default_factory=dict)
    calls: dict[int, _Taint] = field(default_factory=dict)


class DataflowAnalyzer:
    """Computes dataset -> dataset flows from accesses attached to call sites."""

    def infer(self, model: CodeModel, call_accesses: Mapping[int, list[Access]]) -> list[Flow]:
        return _Run(model, call_accesses).execute()


class _Run:
    def __init__(self, model: CodeModel, call_accesses: Mapping[int, list[Access]]) -> None:
        self._accesses = call_accesses
        self._functions: dict[str, FunctionDef] = {f.scope: f for f in model.functions}
        self._by_name: dict[str, str] = {f.name: f.scope for f in model.functions if f.class_name is None}
        self._events: dict[str, list[Event]] = defaultdict(list)
        for event in model.events():
            self._events[event.scope].append(event)
        self._order = [MODULE_SCOPE, *(s for s in self._events if s != MODULE_SCOPE)]
        self._summaries: dict[str, _Summary] = {scope: _Summary() for scope in self._functions}
        self._class_vars: dict[str, dict[str, _Taint]] = defaultdict(dict)
        self._module = _ScopeState()
        self._flows: dict[tuple[str, str, str, int], Flow] = {}

    def execute(self) -> list[Flow]:
        for _ in range(_MAX_ITERATIONS):
            before = {scope: summary.snapshot() for scope, summary in self._summaries.items()}
            self._flows.clear()
            self._module = _ScopeState()
            for scope in self._order:
                self._run_scope(scope)
            after = {scope: summary.snapshot() for scope, summary in self._summaries.items()}
            if before == after:
                break
        return list(self._flows.values())

    # ---------------------------------------------------------------- scope
    def _run_scope(self, scope: str) -> None:
        state = self._module if scope == MODULE_SCOPE else _ScopeState()
        function = self._functions.get(scope)
        if function is not None:
            for param in function.params:
                state.variables[param] = frozenset({_Param(scope, param)})
        for event in self._events.get(scope, []):
            if isinstance(event, CallSite):
                self._on_call(event, scope, state, function)
            elif isinstance(event, Assignment):
                taint = self._taint(event.names, event.inputs, state, function)
                for target in event.targets:
                    self._assign(target, taint, state, function)
            elif isinstance(event, Return) and scope in self._summaries:
                self._summaries[scope].returns |= self._taint(event.names, event.inputs, state, function)

    def _on_call(self, call: CallSite, scope: str, state: _ScopeState, function: FunctionDef | None) -> None:
        incoming = self._taint(call.names, call.inputs, state, function)
        callee_scope = self._resolve_local(call, function)
        if callee_scope is not None and callee_scope != scope:
            state.calls[call.id] = self._apply_summary(callee_scope, call, scope, state, function)
            return
        accesses = self._accesses.get(call.id, [])
        reads = frozenset(a.dataset for a in accesses if a.mode.reads)
        for write in (a for a in accesses if a.mode.writes):
            self._record_write(write, incoming - {write.dataset}, scope)
        state.calls[call.id] = incoming | reads

    def _apply_summary(
        self, callee_scope: str, call: CallSite, scope: str, state: _ScopeState, function: FunctionDef | None
    ) -> _Taint:
        summary = self._summaries[callee_scope]
        binding = self._bind(self._functions[callee_scope], call, state, function)
        for write, dependencies in list(summary.writes):
            self._record_write(write, _instantiate(dependencies, callee_scope, binding), scope)
        return _instantiate(summary.returns, callee_scope, binding)

    def _record_write(self, write: Access, dependencies: Iterable[_Item], scope: str) -> None:
        params: set[_Item] = set()
        for item in dependencies:
            if isinstance(item, _Param):
                params.add(item)
                continue
            if item.id == write.dataset.id:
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
                ),
            )
        if params and scope in self._summaries:
            self._summaries[scope].writes.setdefault((write, frozenset(params)), None)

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


def _instantiate(items: Iterable[_Item], scope: str, binding: Mapping[str, _Taint]) -> _Taint:
    result: set[_Item] = set()
    for item in items:
        if isinstance(item, _Param) and item.scope == scope:
            result |= binding.get(item.name, _EMPTY)
        else:
            result.add(item)
    return frozenset(result)
