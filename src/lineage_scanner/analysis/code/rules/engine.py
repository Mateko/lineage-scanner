"""Matches call sites against :class:`CallRule` objects."""

from __future__ import annotations

import itertools
import re
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Final

from lineage_scanner.analysis.code.model import Argument, Assignment, CallSite
from lineage_scanner.analysis.code.rules.model import (
    AssignmentRule,
    CallRule,
    ModeStrategy,
    Priority,
    ValueFilter,
)
from lineage_scanner.analysis.sql.detection import looks_like_sql
from lineage_scanner.domain.models import AccessMode
from lineage_scanner.domain.naming import DatasetResolver, has_data_extension, is_table_identifier, known_scheme

_PLACEHOLDER: Final = re.compile(r"\{([^{}]+)\}")
_WILDCARD: Final = "*"
_MAX_TARGETS: Final = 32
_URL_SCHEMES: Final = frozenset({"http", "https", "ws", "wss", "ftp", "ftps", "sftp", "grpc", "grpcs"})
_READ_METHODS: Final = frozenset({"get", "head", "options", "fetch", "read", "download", "list", "query"})
_WRITE_METHODS: Final = frozenset({"post", "put", "patch", "delete", "upload", "send", "write", "publish"})
_CONNECTION_PROBE: Final = DatasetResolver()
#: Filters whose whole point is the *shape* of the value - a runtime-only value cannot satisfy them.
_SHAPE_FILTERS: Final = frozenset({ValueFilter.ROUTE, ValueFilter.TABLE})


@dataclass(frozen=True, slots=True)
class ResolvedTarget:
    """A dataset identifier produced by a rule (``text is None`` -> dynamic)."""

    text: str | None
    static: bool
    expression: str
    arguments: tuple[Argument, ...] = ()


@dataclass(frozen=True, slots=True)
class RuleMatch:
    rule: CallRule
    call: CallSite
    targets: tuple[ResolvedTarget, ...]
    mode: AccessMode | None
    http_method: str | None = None


class RuleEngine:
    """Indexes rules by the last callee segment for fast matching."""

    def __init__(self, rules: Iterable[CallRule], assignment_rules: Iterable[AssignmentRule] = ()) -> None:
        self._rules = tuple(sorted(rules, key=lambda r: -r.priority))
        self._assignment_rules = tuple(assignment_rules)
        self._index: dict[str, list[CallRule]] = defaultdict(list)
        for rule in self._rules:
            for key in {_pattern_key(p) for p in rule.patterns}:
                self._index[key].append(rule)
        for bucket in self._index.values():
            bucket.sort(key=lambda r: -r.priority)

    @property
    def rules(self) -> tuple[CallRule, ...]:
        return self._rules

    @property
    def assignment_rules(self) -> tuple[AssignmentRule, ...]:
        return self._assignment_rules

    def candidates(self, callee: str, language: str | None = None) -> list[CallRule]:
        """Rules possibly matching ``callee``; language-specific rules first within a tier."""
        key = callee.rsplit(".", 1)[-1].lower()
        merged = {id(r): r for r in (*self._index.get(key, ()), *self._index.get(_WILDCARD, ()))}
        return sorted(merged.values(), key=lambda r: (-r.priority, not (language and language in r.languages)))

    def match(self, call: CallSite, language: str) -> list[RuleMatch]:
        """All matches from the highest priority tier that produced targets."""
        matches: list[RuleMatch] = []
        tier: int | None = None
        for rule in self.candidates(call.callee, language):
            if tier is not None and rule.priority < tier:
                break
            if not rule.applies_to(language) or not rule.matches(call.callee):
                continue
            targets = resolve_targets(rule, call)
            if not targets:
                continue
            tier = rule.priority
            mode, method = resolve_mode(rule, call)
            matches.append(RuleMatch(rule, call, targets, mode, method))
        return matches

    def match_assignment(self, assignment: Assignment, language: str) -> list[AssignmentRule]:
        if assignment.value is None:
            return []
        return [
            rule
            for rule in self._assignment_rules
            if rule.applies_to(language) and any(rule.matches(t) for t in assignment.targets)
        ]


def _pattern_key(pattern: str) -> str:
    last = pattern.rsplit(".", 1)[-1]
    return _WILDCARD if any(ch in last for ch in "*?[") else last.lower()


# ------------------------------------------------------------------ targets
def resolve_targets(rule: CallRule, call: CallSite) -> tuple[ResolvedTarget, ...]:
    template = rule.target
    specs = _PLACEHOLDER.findall(template)
    if not specs:
        return (ResolvedTarget(template, True, template),)
    choices: list[tuple[str, list[str], Argument | None]] = []
    for spec in specs:
        argument = find_argument(spec, call, rule.filter)
        values = list(argument.candidates) if argument is not None else []
        choices.append((spec, values, argument))
    if all(not values for _, values, _ in choices):
        return _dynamic_or_default(rule, choices)
    targets: list[ResolvedTarget] = []
    pools: list[list[str | None]] = [list(values) or [None] for _, values, _ in choices]
    products = itertools.product(*pools)
    for combination in itertools.islice(products, _MAX_TARGETS):
        text = template
        for (spec, _, argument), value in zip(choices, combination, strict=True):
            replacement = value if value is not None else "{" + (argument.expression if argument else spec) + "}"
            text = text.replace("{" + spec + "}", replacement, 1)
        if not passes_filter(text, rule.filter):
            continue
        used = tuple(a for _, _, a in choices if a is not None)
        static = all(a.static for a in used) and all(v is not None for v in combination)
        targets.append(ResolvedTarget(text, static, ", ".join(a.expression for a in used), used))
    return tuple(targets)


def _dynamic_or_default(
    rule: CallRule, choices: list[tuple[str, list[str], Argument | None]]
) -> tuple[ResolvedTarget, ...]:
    if rule.default_value is not None:
        return (ResolvedTarget(rule.default_value, True, rule.default_value),)
    arguments = [a for _, _, a in choices if a is not None]
    if not arguments or rule.priority <= Priority.GENERIC or rule.filter in _SHAPE_FILTERS:
        return ()
    expression = ", ".join(a.expression or "?" for a in arguments)
    return (ResolvedTarget(None, False, expression, tuple(arguments)),)


def find_argument(spec: str, call: CallSite, value_filter: ValueFilter) -> Argument | None:
    for alternative in (alt.strip() for alt in spec.split("|")):
        argument: Argument | None
        if alternative == "*":
            argument = next(
                (a for a in call.arguments if any(passes_filter(v, value_filter) for v in a.candidates)),
                None,
            )
        elif alternative.startswith("^") and alternative[1:].isdigit():
            argument = call.receiver_argument(int(alternative[1:]))
        elif alternative.isdigit():
            argument = call.argument(position=int(alternative))
        else:
            argument = call.argument(keyword=alternative)
        if argument is not None:
            return argument
    return None


def passes_filter(value: str, value_filter: ValueFilter) -> bool:
    value = value.strip()
    if not value:
        return False
    match value_filter:
        case ValueFilter.ANY:
            return True
        case ValueFilter.URL:
            return _is_url(value)
        case ValueFilter.URL_OR_PATH:
            return _is_url(value) or (value.startswith("/") and "\n" not in value and " " not in value)
        case ValueFilter.URI:
            return known_scheme(value) is not None or _CONNECTION_PROBE.from_connection_string(value) is not None
        case ValueFilter.PATH:
            return "\n" not in value and (
                has_data_extension(value)
                or known_scheme(value) is not None
                or (("/" in value or "\\" in value) and value.count(" ") <= 2)
            )
        case ValueFilter.SQL:
            return looks_like_sql(value)
        case ValueFilter.SQL_OR_TABLE:
            return looks_like_sql(value) or is_table_identifier(value)
        case ValueFilter.TABLE:
            return is_table_identifier(value)
        case ValueFilter.ROUTE:
            return value.startswith("/") and " " not in value and "\n" not in value and not value.startswith("//")
        case ValueFilter.DATA_FILE:
            scheme = known_scheme(value)
            return "\n" not in value and (
                (has_data_extension(value) and value.count(" ") <= 1)
                or (scheme is not None and scheme not in _URL_SCHEMES and scheme != "jdbc")
            )


def _is_url(value: str) -> bool:
    scheme = known_scheme(value)
    if scheme in _URL_SCHEMES:
        return True
    return value.startswith("{") and "}/" in value and " " not in value


# -------------------------------------------------------------------- modes
def resolve_mode(rule: CallRule, call: CallSite) -> tuple[AccessMode | None, str | None]:
    match rule.mode:
        case ModeStrategy.SQL:
            return None, None
        case ModeStrategy.FILE_MODE:
            return _file_mode(_template_value(rule.mode_arg, call)), None
        case ModeStrategy.HTTP_METHOD:
            return _http_mode(rule, call)
        case _:
            return AccessMode(rule.mode.value), None


def _template_value(template: str | None, call: CallSite) -> str | None:
    if not template:
        return None
    specs = _PLACEHOLDER.findall(template)
    if not specs:
        return template
    argument = find_argument(specs[0], call, ValueFilter.ANY)
    return argument.value if argument is not None else None


def _file_mode(flag: str | None) -> AccessMode:
    if not flag:
        return AccessMode.READ
    flag = flag.lower()
    writes = any(ch in flag for ch in "wax")
    if "+" in flag:
        return AccessMode.READ_WRITE
    return AccessMode.WRITE if writes else AccessMode.READ


def _http_mode(rule: CallRule, call: CallSite) -> tuple[AccessMode, str | None]:
    method = _template_value(rule.mode_arg, call)
    if method is None:
        last = call.callee.rsplit(".", 1)[-1].lower().removesuffix("async").removesuffix("_async")
        method = next((m for m in (*_READ_METHODS, *_WRITE_METHODS) if last.startswith(m)), None)
    if method is None:
        return AccessMode.READ, None
    lowered = method.lower()
    mode = AccessMode.WRITE if any(lowered.startswith(m) for m in _WRITE_METHODS) else AccessMode.READ
    upper = lowered.upper() if lowered in {"get", "post", "put", "patch", "delete", "head", "options"} else None
    return mode, upper
