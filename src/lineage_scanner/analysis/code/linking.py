"""Cross-module data-flow: resolves the symbolic summaries every Python module exported.

Each project function gets an *effective summary* expressed in terms of its own parameters only:

* ``returns`` - datasets (or parameters, or still-parameterised reads) its return value derives from,
* ``writes`` - writes whose inputs still depend on parameters,
* ``template_writes`` / ``accesses`` - accesses whose dataset name still depends on parameters.

Summaries are computed callees-first over the strongly connected components of the project call graph (a
bounded worklist fixpoint inside recursive components). At every call site the callee's summary is instantiated with
the call's arguments: concrete parts become flows and accesses attributed to the call site, the rest is
lifted into the caller's summary - so ``lake.save(df, "s3://lake/px.parquet")`` in ``jobs/daily.py`` yields
the dataset and its upstream flows even though the write itself happens in ``lake.py``.
"""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import Final

import networkx as nx

from lineage_scanner.analysis.sql.mapper import SqlContext, SqlFindings, SqlLineageMapper
from lineage_scanner.domain.linkage import (
    AccessRef,
    CallRef,
    FunctionSummary,
    LinkArgument,
    LinkCall,
    ModuleLinkage,
    ParamRef,
    Symbol,
    TemplateAccess,
    carries,
    placeholders,
    substitute,
)
from lineage_scanner.domain.models import (
    Access,
    Confidence,
    Dataset,
    DatasetKind,
    Diagnostic,
    ExtractionResult,
    Flow,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.domain.redaction import evidence

LINKER_DETECTOR: Final = "dataflow.linked"
LINKED_PATH: Final = "<cross-module>"
_MAX_ROUNDS: Final = 6
_MAX_ITEMS: Final = 256
_MAX_EXPORT_HOPS: Final = 8


@dataclass(frozen=True, slots=True)
class _Formal:
    name: str


@dataclass(frozen=True, slots=True)
class _Pending:
    """A parameterised access whose ``text`` is expressed in the current function's parameters."""

    template: str
    text: str


type _Item = Dataset | _Formal | _Pending


@dataclass(frozen=True, slots=True)
class _TemplateWrite:
    template: str
    text: str
    dependencies: frozenset[_Item]


@dataclass(frozen=True, slots=True)
class _Effective:
    returns: frozenset[_Item] = frozenset()
    writes: frozenset[tuple[Access, frozenset[_Item]]] = frozenset()
    template_writes: frozenset[_TemplateWrite] = frozenset()
    accesses: frozenset[_Pending] = frozenset()


class TemplateMaterializer:
    """Turns a parameterised access, with its parameters substituted, into accesses at a call site."""

    def __init__(self, resolver: DatasetResolver, sql: SqlLineageMapper) -> None:
        self._resolver = resolver
        self._sql = sql

    def materialize(self, template: TemplateAccess, text: str, call: LinkCall) -> SqlFindings:
        attributes = {"via": template.function, "callee": call.target, "linked": "true"}
        if placeholders(text):
            attributes["templated"] = "true"
        if template.sql:
            context = SqlContext(
                job=call.job,
                path=call.location.path,
                line=call.location.line,
                detector=template.access.detector,
                confidence=Confidence.MEDIUM,
                system=template.system,
                attributes=attributes,
                relative_lines=False,
            )
            return self._sql.map_sql(text, context)
        findings = SqlFindings()
        original = template.access
        confidence = Confidence.MEDIUM if original.dataset.is_dynamic else min(original.confidence, Confidence.MEDIUM)
        kind = template.kind if template.kind is not DatasetKind.UNKNOWN else original.dataset.kind
        dataset = self._resolver.resolve(text, kind, system=template.system, namespace=template.namespace)
        if dataset is not None:
            findings.accesses.append(
                Access(
                    dataset=dataset,
                    mode=original.mode,
                    job=call.job,
                    location=call.location,
                    detector=original.detector,
                    confidence=confidence,
                    evidence=evidence(f"{call.target}(...) -> {text}"),
                    attributes=freeze_attributes(attributes),
                )
            )
        return findings


class CrossModuleLinker:
    """Links :class:`ModuleLinkage` summaries into flows and accesses spanning modules."""

    def __init__(self, materializer: TemplateMaterializer) -> None:
        self._materializer = materializer

    @classmethod
    def create(cls, resolver: DatasetResolver, sql: SqlLineageMapper) -> CrossModuleLinker:
        return cls(TemplateMaterializer(resolver, sql))

    def link(self, linkages: Iterable[ModuleLinkage]) -> ExtractionResult:
        return _Link(list(linkages), self._materializer).run()


class _Link:
    def __init__(self, linkages: list[ModuleLinkage], materializer: TemplateMaterializer) -> None:
        self._materializer = materializer
        self._functions: dict[str, FunctionSummary] = {f.name: f for m in linkages for f in m.functions}
        self._scopes = {f.name: f.name.removeprefix(f"{m.module}.") for m in linkages for f in m.functions}
        self._calls: dict[str, LinkCall] = {c.key: c for m in linkages for c in m.calls}
        self._by_caller: dict[str, list[LinkCall]] = defaultdict(list)
        for call in self._calls.values():
            self._by_caller[call.caller].append(call)
        self._exports: dict[str, dict[str, str]] = {m.module: dict(m.exports) for m in linkages if m.exports}
        self._templates: dict[str, TemplateAccess] = {t.id: t for f in self._functions.values() for t in f.templates}
        self._targets: dict[str, FunctionSummary | None] = {}
        self._callers: dict[str, set[str]] = defaultdict(set)
        self._effective: dict[str, _Effective] = {}
        self._materialized: dict[tuple[str, str, str], SqlFindings] = {}
        self._transfers: dict[tuple[str, str], dict[Access, None]] = defaultdict(dict)
        self._accesses: dict[Access, None] = {}
        self._flows: dict[tuple[str, str, str, int], Flow] = {}
        self._diagnostics: dict[Diagnostic, None] = {}

    def run(self) -> ExtractionResult:
        for component, cyclic in self._components():
            if cyclic:
                self._solve(component)
            else:
                self._effective[component[0]] = self._summarise(self._functions[component[0]])
        self._transfer_flows()
        return ExtractionResult(
            path=LINKED_PATH,
            language="python",
            accesses=list(self._accesses),
            flows=list(self._flows.values()),
            diagnostics=list(self._diagnostics),
        )

    def _solve(self, component: list[str]) -> None:
        """Worklist fixpoint inside a recursive component: a changed summary re-queues its callers only."""
        members = set(component)
        queue, queued = deque(component), set(component)
        budget = _MAX_ROUNDS * len(component)
        while queue and budget:
            budget -= 1
            name = queue.popleft()
            queued.discard(name)
            summary = self._summarise(self._functions[name])
            if summary == self._effective.get(name):
                continue
            self._effective[name] = summary
            for caller in self._callers.get(name, ()):
                if caller in members and caller not in queued:
                    queue.append(caller)
                    queued.add(caller)

    # ------------------------------------------------------------- ordering
    def _components(self) -> Iterator[tuple[list[str], bool]]:
        """Strongly connected components of the call graph, callees first."""
        graph: nx.DiGraph[str] = nx.DiGraph()
        graph.add_nodes_from(self._functions)
        for call in self._calls.values():
            target = self._target(call)
            if target is not None and call.caller in self._functions:
                graph.add_edge(call.caller, target.name)
                self._callers[target.name].add(call.caller)
        condensed = nx.condensation(graph)
        for node in reversed(list(nx.topological_sort(condensed))):
            members = sorted(condensed.nodes[node]["members"])
            cyclic = len(members) > 1 or graph.has_edge(members[0], members[0])
            yield members, cyclic

    def _target(self, call: LinkCall) -> FunctionSummary | None:
        if call.target not in self._targets:
            self._targets[call.target] = self._function(call.target, 0)
        return self._targets[call.target]

    def _function(self, name: str, hops: int) -> FunctionSummary | None:
        """The summary of ``name``, following re-exports (``pkg.load`` -> ``pkg.io.load``)."""
        found = self._functions.get(name)
        if found is not None or hops > _MAX_EXPORT_HOPS:
            return found
        parts = name.split(".")
        for cut in range(len(parts) - 1, 0, -1):
            exports = self._exports.get(".".join(parts[:cut]))
            alias = exports.get(parts[cut]) if exports else None
            if alias is not None:
                return self._function(".".join([alias, *parts[cut + 1 :]]), hops + 1)
        return None

    # ------------------------------------------------------------ summaries
    def _summarise(self, function: FunctionSummary) -> _Effective:
        returns = self._translate_all(function.returns, function)
        writes: set[tuple[Access, frozenset[_Item]]] = set()
        template_writes: set[_TemplateWrite] = set()
        pending = {_Pending(t.id, t.text) for t in function.templates}
        for write in function.writes:
            dependencies = self._translate_all(write.dependencies, function)
            if write.template is None:
                self._write(write.access, dependencies, write.access.job, write.access.location, writes, function)
            elif write.template in self._templates:
                template = self._templates[write.template]
                template_writes.add(_TemplateWrite(template.id, template.text, dependencies))
        for call in self._by_caller.get(function.name, ()):
            callee = self._target(call)
            effective = self._effective.get(callee.name) if callee is not None else None
            if callee is None or effective is None:
                continue
            binding = _Binding(call, callee)
            for access, dependencies in effective.writes:
                found = self._instantiate(dependencies, binding, function)
                self._write(access, found, call.job, call.location, writes, function)
            for template_write in effective.template_writes:
                text = binding.text(template_write.text)
                dependencies = self._instantiate(template_write.dependencies, binding, function)
                if text is None:
                    for placeholder in self._placeholders(template_write.template):
                        if placeholder.mode.writes:
                            self._write(placeholder, dependencies, call.job, call.location, writes, function)
                elif _is_concrete(text, function):
                    for access in self._materialize(template_write.template, text, call).accesses:
                        if access.mode.writes:
                            self._write(access, dependencies, call.job, call.location, writes, function)
                else:
                    template_writes.add(_TemplateWrite(template_write.template, text, dependencies))
            for parameterised in effective.accesses:
                text = binding.text(parameterised.text)
                if text is None:
                    continue
                if _is_concrete(text, function):
                    self._materialize(parameterised.template, text, call)
                else:
                    pending.add(_Pending(parameterised.template, text))
        return _Effective(_cap(returns), _cap(writes), _cap(template_writes), _cap(pending))

    def _translate_all(self, symbols: Iterable[Symbol], function: FunctionSummary) -> frozenset[_Item]:
        """Exported symbols of ``function`` in terms of ``function``'s own parameters.

        What a call returns may depend on what it is given, and that on the call itself (``self.seen =
        advance(self.seen)``). The result is the union over every symbol reached, so each is visited once.
        """
        items: set[_Item] = set()
        pending, seen = list(symbols), set[Symbol]()
        while pending:
            symbol = pending.pop()
            if symbol in seen:
                continue
            seen.add(symbol)
            match symbol:
                case Dataset():
                    items.add(symbol)
                case ParamRef(owner, name):
                    if owner == function.name:
                        items.add(_Formal(name))
                case CallRef(key):
                    call = self._calls.get(key)
                    callee = self._target(call) if call is not None else None
                    effective = self._effective.get(callee.name) if callee is not None else None
                    if call is not None and callee is not None and effective is not None:
                        found, arguments = self._bind(effective.returns, _Binding(call, callee), function)
                        items |= found
                        pending.extend(arguments)
                case AccessRef(template_id, calls):
                    items |= self._resolve_access(template_id, calls, function)
        return frozenset(items)

    def _resolve_access(self, template_id: str, calls: tuple[str, ...], function: FunctionSummary) -> frozenset[_Item]:
        template = self._templates.get(template_id)
        if template is None:
            return frozenset()
        text: str | None = template.text
        last: LinkCall | None = None
        for key in calls:
            call = self._calls.get(key)
            callee = self._target(call) if call is not None else None
            if call is None or callee is None or text is None:
                return frozenset()
            text, last = _Binding(call, callee).text(text), call
        if text is None:
            return self._fallback(template_id)
        if last is None or not _is_concrete(text, function):
            return frozenset({_Pending(template_id, text)})
        return self._read_datasets(template_id, text, last)

    def _instantiate(self, items: Iterable[_Item], binding: _Binding, function: FunctionSummary) -> frozenset[_Item]:
        """A callee's summary items seen from the caller ``function`` through ``binding``."""
        found, arguments = self._bind(items, binding, function)
        return frozenset(found) | self._translate_all(arguments, function)

    def _bind(
        self, items: Iterable[_Item], binding: _Binding, function: FunctionSummary
    ) -> tuple[set[_Item], set[Symbol]]:
        """:meth:`_instantiate` with the arguments that stand for parameters still to be translated."""
        found: set[_Item] = set()
        arguments: set[Symbol] = set()
        for item in items:
            if isinstance(item, Dataset):
                found.add(item)
            elif isinstance(item, _Formal):
                argument = binding.argument(item.name)
                if argument is not None:
                    arguments |= argument.taint
            else:
                text = binding.text(item.text)
                if text is None:
                    found |= self._fallback(item.template)
                elif _is_concrete(text, function):
                    found |= self._read_datasets(item.template, text, binding.call)
                else:
                    found.add(_Pending(item.template, text))
        return found, arguments

    def _placeholders(self, template_id: str) -> tuple[Access, ...]:
        """Accesses found in the callee itself whose dataset is worth reporting (templated, not dynamic)."""
        template = self._templates.get(template_id)
        accesses = template.accesses if template is not None else ()
        return tuple(access for access in accesses if not access.dataset.is_dynamic)

    def _fallback(self, template_id: str) -> frozenset[_Item]:
        """Datasets of a parameterised read whose parameters a call site leaves unknown."""
        return frozenset(access.dataset for access in self._placeholders(template_id) if access.mode.reads)

    # ------------------------------------------------------------- emission
    def _write(
        self,
        write: Access,
        dependencies: frozenset[_Item],
        job: Job,
        location: SourceLocation,
        pending: set[tuple[Access, frozenset[_Item]]],
        function: FunctionSummary,
    ) -> None:
        """Flows for the resolved inputs of ``write``; inputs still depending on parameters stay pending."""
        unresolved: set[_Item] = set()
        for item in dependencies:
            if not isinstance(item, Dataset):
                unresolved.add(item)
            elif item.id != write.dataset.id and carries(item, write):
                key = (item.id, write.dataset.id, job.id, location.line)
                self._flows.setdefault(
                    key,
                    Flow(
                        source=item,
                        target=write.dataset,
                        job=job,
                        location=location,
                        detector=LINKER_DETECTOR,
                        confidence=min(write.confidence, Confidence.MEDIUM),
                        scope=self._scopes.get(function.name, ""),
                    ),
                )
        if unresolved:
            pending.add((write, frozenset(unresolved)))

    def _materialize(self, template_id: str, text: str, call: LinkCall) -> SqlFindings:
        key = (template_id, text, call.key)
        found = self._materialized.get(key)
        if found is None:
            template = self._templates[template_id]
            found = self._materializer.materialize(template, text, call)
            self._materialized[key] = found
            if not template.sql and template.origin:
                self._transfers[(template.origin, call.key)].update(dict.fromkeys(found.accesses))
            self._accesses.update(dict.fromkeys(found.accesses))
            for flow in found.flows:
                self._flows.setdefault((flow.source.id, flow.target.id, flow.job.id, flow.location.line), flow)
            self._diagnostics.update(dict.fromkeys(found.diagnostics))
        return found

    def _transfer_flows(self) -> None:
        """A call that both reads and writes (``upload_file``) moves data, also when materialised at a call site."""
        for accesses in self._transfers.values():
            reads = [a for a in accesses if a.mode.reads]
            for write in (a for a in accesses if a.mode.writes):
                for read in reads:
                    if read.dataset.id != write.dataset.id:
                        flow = Flow(
                            read.dataset,
                            write.dataset,
                            write.job,
                            write.location,
                            write.detector,
                            min(read.confidence, write.confidence),
                        )
                        self._flows.setdefault(
                            (read.dataset.id, write.dataset.id, write.job.id, write.location.line), flow
                        )

    def _read_datasets(self, template_id: str, text: str, call: LinkCall) -> frozenset[_Item]:
        accesses = self._materialize(template_id, text, call).accesses
        return frozenset(a.dataset for a in accesses if a.mode.reads)


@dataclass(slots=True)
class _Binding:
    """Arguments of ``call`` by parameter name of ``callee``."""

    call: LinkCall
    callee: FunctionSummary
    arguments: dict[str, LinkArgument] = field(default_factory=dict)

    def __post_init__(self) -> None:
        params = self.callee.params
        offset = 1 if self.callee.is_method and self.call.bound else 0
        for argument in self.call.arguments:
            if argument.keyword is not None:
                if argument.keyword in params:
                    self.arguments[argument.keyword] = argument
            elif argument.position is not None and argument.position + offset < len(params):
                self.arguments[params[argument.position + offset]] = argument

    def argument(self, name: str) -> LinkArgument | None:
        return self.arguments.get(name)

    def text(self, template: str) -> str | None:
        """``template`` (in callee parameters) in the caller's terms; ``None`` when a parameter is unknown."""
        values: dict[str, str] = {}
        for name in placeholders(template):
            if name not in self.callee.params:
                continue
            argument = self.arguments.get(name)
            value = argument.text() if argument is not None else None
            if value is None:
                return None
            values[name] = value
        return substitute(template, values)


def _is_concrete(text: str, function: FunctionSummary) -> bool:
    """No placeholder of ``text`` is a parameter of ``function`` (the caller can name the dataset)."""
    return not any(name in function.params for name in placeholders(text))


def _cap[T](items: Iterable[T]) -> frozenset[T]:
    """Bound summary growth (recursive string building could otherwise grow without limit)."""
    collected = list(items)
    if len(collected) <= _MAX_ITEMS:
        return frozenset(collected)
    return frozenset(sorted(collected, key=repr)[:_MAX_ITEMS])
