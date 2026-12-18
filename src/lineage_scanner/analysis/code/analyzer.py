"""Turns a :class:`CodeModel` into accesses and flows.

Pipeline (each step is a separate collaborator, injected for testability):

1. :class:`RuleEngine` matches call sites and declarations,
2. SQL found in arguments is analysed by :class:`SqlLineageMapper`,
3. unconsumed string literals are classified by :class:`LiteralClassifier`,
4. :class:`DataflowAnalyzer` derives dataset -> dataset flows and, for modules of the scanned project, a
   symbolic :class:`~lineage_scanner.domain.linkage.ModuleLinkage` (calls into other project modules,
   accesses whose dataset is named by a parameter) that the cross-module linker resolves later,
5. workflows (Airflow, Dagster, Prefect) move findings into their task jobs; Dagster assets are named where
   their IO managers store them, when the repository says so (:mod:`~lineage_scanner.analysis.code.dagster_io`).

What a web application does through its ORM models and for its routes (:mod:`~.orm`, :mod:`~.application`) is read
between steps 3 and 4: an endpoint is written with what its handler returns, and read by what a request changes.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, replace
from typing import Final

from lineage_scanner.analysis.code.application import ApplicationFacts, Route
from lineage_scanner.analysis.code.dagster_io import DagsterStorage, with_storage
from lineage_scanner.analysis.code.dataflow import ApplicationContext, DataflowAnalyzer, Handler, LinkContext
from lineage_scanner.analysis.code.literals import LiteralClassifier, LiteralKind
from lineage_scanner.analysis.code.model import Assignment, CodeModel, FunctionDef
from lineage_scanner.analysis.code.modules import ModuleResolver, module_name
from lineage_scanner.analysis.code.orchestration import attribute_tasks
from lineage_scanner.analysis.code.orm import OrmInterpreter, OrmUses
from lineage_scanner.analysis.code.rules.engine import ResolvedTarget, RuleEngine, RuleMatch
from lineage_scanner.analysis.code.rules.model import AssignmentRule, ModeStrategy
from lineage_scanner.analysis.sql.detection import looks_like_sql
from lineage_scanner.analysis.sql.mapper import SqlContext, SqlFindings, SqlLineageMapper
from lineage_scanner.domain.linkage import TemplateAccess, placeholders
from lineage_scanner.domain.models import (
    PARAMETERS_ATTRIBUTE,
    SERVER_ROLE,
    SUMMARY_ATTRIBUTE,
    Access,
    AccessMode,
    Confidence,
    Dataset,
    DatasetKind,
    DatasetSchema,
    ExtractionResult,
    Flow,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.domain.redaction import evidence

ROUTE_DETECTOR: Final = "web.route"
_ANSWERING: Final = frozenset({"GET", "HEAD"})
"""Methods whose response is data - and ``POST``, where the handler changes nothing (a search). What a change returns
acknowledges it."""
_COMMITS: Final = frozenset({"commit", "flush"})
_YELLOW_KEYS: Final = frozenset({"Equity", "Index", "Comdty", "Curncy", "Govt", "Corp", "Mtge", "Muni", "Pfd"})


@dataclass(frozen=True, slots=True)
class CodeAnalysisOptions:
    include_dynamic: bool = True
    include_literals: bool = True


class CodeAnalyzer:
    def __init__(
        self,
        rules: RuleEngine,
        sql: SqlLineageMapper,
        resolver: DatasetResolver,
        classifier: LiteralClassifier,
        dataflow: DataflowAnalyzer | None = None,
        options: CodeAnalysisOptions | None = None,
        modules: ModuleResolver | None = None,
        dagster: DagsterStorage | None = None,
        application: ApplicationFacts | None = None,
    ) -> None:
        self._rules = rules
        self._sql = sql
        self._resolver = resolver
        self._classifier = classifier
        self._dataflow = dataflow or DataflowAnalyzer()
        self._options = options or CodeAnalysisOptions()
        self._modules = modules
        self._dagster = dagster
        self._application = application

    def analyze(self, model: CodeModel, job: Job, path: str) -> ExtractionResult:
        result = ExtractionResult(path=path, language=model.language, jobs=[job])
        call_accesses: dict[int, list[Access]] = defaultdict(list)
        module = self._module_of(model, path)
        functions = {f.scope: f for f in model.functions}
        templates: dict[int, list[TemplateAccess]] = defaultdict(list)
        covered: set[Access] = set()
        consumed: set[str] = set()
        orm = self._orm_uses(model, job, path)
        for call in model.calls:
            if call.id in orm.explained:
                continue
            seen: set[tuple[str, AccessMode]] = set()
            transfers: list[Access] = []
            for match in self._rules.match(call, model.language):
                findings = self._materialize(match, job, path)
                fresh = [a for a in findings.accesses if (a.dataset.id, a.mode) not in seen]
                seen.update((a.dataset.id, a.mode) for a in fresh)
                call_accesses[call.id].extend(fresh)
                result.accesses.extend(fresh)
                result.flows.extend(findings.flows)
                result.diagnostics.extend(findings.diagnostics)
                consumed.update(_consumed_values(match))
                if match.rule.mode is not ModeStrategy.SQL:
                    transfers.extend(fresh)
                if module is not None:
                    found = self._template(match, fresh, functions.get(call.scope), module, job, path)
                    if found is not None and not any(t.text == found.text for t in templates[call.id]):
                        templates[call.id].append(replace(found, id=f"{found.id}:{len(templates[call.id])}"))
                        covered.update(fresh)
            result.flows.extend(_transfer_flows(transfers))
        for assignment in model.assignments:
            for rule in self._rules.match_assignment(assignment, model.language):
                findings = self._declaration(rule, assignment, job, path)
                if findings.accesses:
                    consumed.add(assignment.value or "")
                result.accesses.extend(findings.accesses)
                result.flows.extend(findings.flows)
        if self._options.include_literals:
            self._literals(model, job, path, consumed, result)
        link = self._link_context(module, job, path, templates, covered)
        for call_id, accesses in orm.calls.items():
            call_accesses[call_id].extend(accesses)
        result.accesses.extend(orm.accesses)
        application = self._application_context(model, job, path, orm, result)
        dataflow = self._dataflow.analyze(model, call_accesses, link, application)
        result.flows.extend(dataflow.flows)
        if module is not None and dataflow.linkage is not None and self._modules is not None:
            exports = tuple(
                (alias, target)
                for alias, qualified in sorted(model.imports.items())
                if (target := self._modules.resolve_callee(qualified, module)) is not None
            )
            linkage = replace(dataflow.linkage, exports=exports)
            result.linkage = None if linkage.is_empty else linkage
        if model.dags:
            dags = with_storage(model.dags, self._dagster, path) if self._dagster is not None else model.dags
            result = attribute_tasks(result, dags, job, self._resolver)
        return result.deduplicated()

    def _orm_uses(self, model: CodeModel, job: Job, path: str) -> OrmUses:
        """What the module does to tables through ORM models."""
        facts = self._application
        if facts is None or model.language != "python":
            return OrmUses()
        module = module_name(path)
        return OrmInterpreter(model, job, path, self._resolver, lambda name: facts.model(name, module)).run()

    def _application_context(
        self, model: CodeModel, job: Job, path: str, orm: OrmUses, result: ExtractionResult
    ) -> ApplicationContext | None:
        """How data moves through ORM models, and the handlers of routes (their endpoints join ``result``)."""
        facts = self._application
        if facts is None or model.language != "python":
            return None
        module = module_name(path)
        functions = {f"{module}.{f.scope}": f for f in model.functions}
        handlers: dict[str, list[Handler]] = defaultdict(list)
        changing = {c.scope for c in model.calls if c.callee.rpartition(".")[2] in _COMMITS}
        changing.update(a.attributes["scope"] for a in orm.accesses if a.mode.writes)
        for route in facts.routes(module):
            function = functions.get(route.function)
            endpoint = self._resolver.resolve(route.path, DatasetKind.API) if function is not None else None
            if function is None or endpoint is None:
                continue
            served = [_served(endpoint, method, function, job, path, route) for method in route.methods]
            result.accesses.extend(served)
            if route.fields:
                result.schemas.append(DatasetSchema(endpoint, route.fields, path, ROUTE_DETECTOR))
            answering = _ANSWERING if function.scope in changing else _ANSWERING | {"POST"}
            response = next((a for a in served if a.attributes["http_method"] in answering), None)
            handlers[function.scope].append(Handler(endpoint, frozenset(route.inputs), response))
        return ApplicationContext(handlers, orm.assignments, orm.queries)

    def _module_of(self, model: CodeModel, path: str) -> str | None:
        """Module name when cross-module linking applies (Python files of an indexed project)."""
        if self._modules is None or model.language != "python" or (not model.functions and not model.imports):
            return None
        return module_name(path)

    def _link_context(
        self,
        module: str | None,
        job: Job,
        path: str,
        templates: dict[int, list[TemplateAccess]],
        covered: set[Access],
    ) -> LinkContext | None:
        if module is None or self._modules is None:
            return None
        index = self._modules
        return LinkContext(
            module,
            job,
            path,
            lambda callee: index.resolve_callee(callee, module),
            dict(templates),
            frozenset(covered),
        )

    def _template(
        self, match: RuleMatch, accesses: list[Access], function: FunctionDef | None, module: str, job: Job, path: str
    ) -> TemplateAccess | None:
        """The access of ``match`` when its dataset is named by parameters of the enclosing function.

        ``df.to_parquet(path)`` (the whole target is a parameter), ``f"s3://lake/{table}.parquet"`` and
        ``f"select * from {table}"`` (parameters inside a template) are materialised per call site by the
        cross-module linker.
        """
        if function is None or len(match.targets) != 1:
            return None
        (target,) = match.targets
        rule, params = match.rule, function.params
        expression = target.expression.strip()
        if target.text is None:
            text = "{" + expression + "}" if expression in params else ""
        else:
            text = "" if target.static else target.text
        names = tuple(name for name in placeholders(text) if name in params)
        if not names:
            return None
        sql = rule.mode is ModeStrategy.SQL
        if not accesses:
            if target.text is not None:
                return None
            dataset = self._resolver.dynamic(target.expression, path, match.call.line, rule.kind)
            mode = match.mode or AccessMode.READ
            accesses = [self._access(match, dataset, mode, job, path, target, confidence=Confidence.LOW, dynamic=True)]
        return TemplateAccess(
            id=f"{module}:{match.call.id}",
            function=f"{module}.{function.scope}",
            text=text,
            params=names,
            accesses=tuple(accesses if sql else accesses[:1]),
            kind=rule.kind,
            sql=sql,
            system=rule.system,
            namespace=rule.namespace,
            origin=f"{module}:{match.call.id}",
        )

    # ------------------------------------------------------------ rule hits
    def _materialize(self, match: RuleMatch, job: Job, path: str) -> SqlFindings:
        findings = SqlFindings()
        rule, call = match.rule, match.call
        for target in match.targets:
            if target.text is None:
                if self._options.include_dynamic:
                    dataset = self._resolver.dynamic(target.expression, path, call.line, rule.kind)
                    findings.accesses.append(
                        self._access(
                            match,
                            dataset,
                            match.mode or AccessMode.READ,
                            job,
                            path,
                            target,
                            confidence=Confidence.LOW,
                            dynamic=True,
                        )
                    )
                continue
            if rule.mode is ModeStrategy.SQL:
                findings.extend(self._sql_target(match, target, job, path))
                continue
            confidence = rule.confidence if target.static else min(rule.confidence, Confidence.MEDIUM)
            for name in _split_symbols(target.text) if rule.kind is DatasetKind.MARKET_DATA else (target.text,):
                resolved = self._resolver.resolve(name, rule.kind, system=rule.system, namespace=rule.namespace)
                if resolved is not None:
                    findings.accesses.append(
                        self._access(
                            match, resolved, match.mode or AccessMode.READ, job, path, target, confidence=confidence
                        )
                    )
        return findings

    def _sql_target(self, match: RuleMatch, target: ResolvedTarget, job: Job, path: str) -> SqlFindings:
        text = target.text or ""
        rule, call = match.rule, match.call
        if looks_like_sql(text):
            context = SqlContext(
                job=job,
                path=path,
                line=call.line,
                detector=rule.id,
                confidence=rule.confidence if target.static else min(rule.confidence, Confidence.MEDIUM),
                system=rule.system,
                attributes=self._attributes(match),
                relative_lines=False,
            )
            return self._sql.map_sql(text, context)
        findings = SqlFindings()
        dataset = self._resolver.table(text, rule.system)
        if dataset is not None:
            findings.accesses.append(
                self._access(match, dataset, AccessMode.READ, job, path, target, confidence=rule.confidence)
            )
        return findings

    def _declaration(self, rule: AssignmentRule, assignment: Assignment, job: Job, path: str) -> SqlFindings:
        value = assignment.value or ""
        findings = SqlFindings()
        if rule.mode is ModeStrategy.SQL:
            if looks_like_sql(value):
                context = SqlContext(
                    job,
                    path,
                    assignment.line,
                    rule.id,
                    rule.confidence,
                    rule.system,
                    {"declaration": assignment.targets[0]},
                    relative_lines=False,
                )
                return self._sql.map_sql(value, context)
            return findings
        dataset = self._resolver.resolve(value, rule.kind, system=rule.system)
        if dataset is None:
            return findings
        findings.accesses.append(
            Access(
                dataset=dataset,
                mode=AccessMode(rule.mode.value) if rule.mode.value in AccessMode else AccessMode.REFERENCE,
                job=job,
                location=SourceLocation(path, assignment.line),
                detector=rule.id,
                confidence=rule.confidence,
                evidence=evidence(f"{assignment.targets[0]} = {value!r}"),
                attributes=freeze_attributes({"declaration": assignment.targets[0], "scope": assignment.scope}),
            )
        )
        return findings

    # --------------------------------------------------------------- literals
    def _literals(self, model: CodeModel, job: Job, path: str, consumed: set[str], result: ExtractionResult) -> None:
        seen: set[tuple[str, int]] = set()
        long_values = sorted((c for c in consumed if len(c) > 12), key=len)
        for literal in model.literals:
            if literal.value in consumed or (literal.value, literal.line) in seen:
                continue
            if len(literal.value) > 6 and any(literal.value in value for value in long_values):
                continue
            seen.add((literal.value, literal.line))
            finding = self._classifier.classify(literal.value)
            if finding is None:
                continue
            if finding.kind is LiteralKind.SQL:
                context = SqlContext(
                    job,
                    path,
                    literal.line,
                    "literal:sql",
                    Confidence.MEDIUM,
                    attributes={"scope": literal.scope},
                    relative_lines=True,
                )
                sql = self._sql.map_sql(finding.value, context)
                result.accesses.extend(sql.accesses)
                result.flows.extend(sql.flows)
                continue
            if finding.dataset is None:
                continue
            result.accesses.append(
                Access(
                    dataset=finding.dataset,
                    mode=AccessMode.REFERENCE,
                    job=job,
                    location=SourceLocation(path, literal.line),
                    detector=f"literal:{finding.kind.value}",
                    confidence=Confidence.MEDIUM if finding.kind is LiteralKind.URI else Confidence.LOW,
                    evidence=evidence(literal.value),
                    attributes=freeze_attributes({"scope": literal.scope}),
                )
            )

    # ---------------------------------------------------------------- helpers
    def _access(
        self,
        match: RuleMatch,
        dataset: Dataset,
        mode: AccessMode,
        job: Job,
        path: str,
        target: ResolvedTarget,
        *,
        confidence: float,
        dynamic: bool = False,
    ) -> Access:
        attributes = dict(self._attributes(match))
        if dynamic:
            attributes["dynamic"] = "true"
        if not target.static and target.text is not None:
            attributes["templated"] = "true"
        return Access(
            dataset=dataset,
            mode=mode,
            job=job,
            location=SourceLocation(path, match.call.line, match.call.column),
            detector=match.rule.id,
            confidence=confidence,
            evidence=evidence(match.call.text or match.call.callee),
            attributes=freeze_attributes(attributes),
        )

    @staticmethod
    def _attributes(match: RuleMatch) -> dict[str, str]:
        rule, call = match.rule, match.call
        values: dict[str, str | None] = {
            "callee": call.callee,
            "scope": call.scope,
            "vendor": rule.vendor,
            "role": rule.role,
            "http_method": match.http_method,
        }
        return {k: v for k, v in values.items() if v}


def _served(endpoint: Dataset, method: str, function: FunctionDef, job: Job, path: str, route: Route) -> Access:
    """The endpoint a function handles: declared here, used by those who call it."""
    return Access(
        dataset=endpoint,
        mode=AccessMode.REFERENCE,
        job=job,
        location=SourceLocation(path, function.line),
        detector=ROUTE_DETECTOR,
        confidence=Confidence.HIGH,
        evidence=f"{method} {endpoint.name} -> {function.name}",
        attributes=freeze_attributes(
            {
                "scope": function.scope,
                "http_method": method,
                "role": SERVER_ROLE,
                **({SUMMARY_ATTRIBUTE: route.summary} if route.summary else {}),
                **({PARAMETERS_ATTRIBUTE: ",".join(f.name for f in route.parameters)} if route.parameters else {}),
            }
        ),
    )


def _transfer_flows(accesses: list[Access]) -> list[Flow]:
    """A single call that both reads and writes (``upload_file``, ``copy``) moves data between them."""
    reads = [a for a in accesses if a.mode.reads]
    writes = [a for a in accesses if a.mode.writes]
    return [
        Flow(r.dataset, w.dataset, w.job, w.location, w.detector, min(r.confidence, w.confidence))
        for w in writes
        for r in reads
        if r.dataset.id != w.dataset.id
    ]


def _split_symbols(text: str) -> list[str]:
    """``"SPY QQQ"`` / ``"AAPL,MSFT"`` -> one dataset per instrument.

    Bloomberg-style tickers (``"SPX Index"``, ``"IBM US Equity"``) are kept whole.
    """
    if "," in text:
        return [part.strip() for part in text.split(",") if part.strip()]
    parts = text.split()
    if len(parts) > 1 and not _YELLOW_KEYS.intersection(parts):
        return parts
    return [text]


def _consumed_values(match: RuleMatch) -> set[str]:
    """Literals attributed to a matched call must not be re-reported as raw literals."""
    values: set[str] = {target.text for target in match.targets if target.text}
    for argument in match.call.arguments:
        values.update(argument.literals)
        values.update(argument.candidates)
    return values
