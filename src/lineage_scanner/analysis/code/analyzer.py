"""Turns a :class:`CodeModel` into accesses and flows.

Pipeline (each step is a separate collaborator, injected for testability):

1. :class:`RuleEngine` matches call sites and declarations,
2. SQL found in arguments is analysed by :class:`SqlLineageMapper`,
3. unconsumed string literals are classified by :class:`LiteralClassifier`,
4. :class:`DataflowAnalyzer` derives dataset -> dataset flows.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Final

from lineage_scanner.analysis.code.dataflow import DataflowAnalyzer
from lineage_scanner.analysis.code.literals import LiteralClassifier, LiteralKind
from lineage_scanner.analysis.code.model import Assignment, CodeModel
from lineage_scanner.analysis.code.rules.engine import ResolvedTarget, RuleEngine, RuleMatch
from lineage_scanner.analysis.code.rules.model import AssignmentRule, ModeStrategy
from lineage_scanner.analysis.sql.detection import looks_like_sql
from lineage_scanner.analysis.sql.mapper import SqlContext, SqlFindings, SqlLineageMapper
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
from lineage_scanner.domain.redaction import evidence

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
    ) -> None:
        self._rules = rules
        self._sql = sql
        self._resolver = resolver
        self._classifier = classifier
        self._dataflow = dataflow or DataflowAnalyzer()
        self._options = options or CodeAnalysisOptions()

    def analyze(self, model: CodeModel, job: Job, path: str) -> ExtractionResult:
        result = ExtractionResult(path=path, language=model.language, jobs=[job])
        call_accesses: dict[int, list[Access]] = defaultdict(list)
        consumed: set[str] = set()
        for call in model.calls:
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
        result.flows.extend(self._dataflow.infer(model, call_accesses))
        return result.deduplicated()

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
