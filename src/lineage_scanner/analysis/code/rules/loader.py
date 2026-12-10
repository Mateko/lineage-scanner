"""Load user-defined rules from YAML files and ``lineage_scanner.rules`` entry points.

YAML format::

    rules:
      - id: acme.prices
        patterns: ["acme.feeds.load_prices", "*.load_prices"]
        kind: market_data
        mode: read
        target: "{symbol|0}"
        namespace: acme-feed
    assignment_rules:
      - id: acme.table
        targets: ["TABLE_NAME"]
        kind: table
"""

from __future__ import annotations

import fnmatch
import logging
from collections.abc import Iterable, Sequence
from importlib.metadata import entry_points
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from lineage_scanner.analysis.code.rules.model import (
    AssignmentRule,
    CallRule,
    ModeStrategy,
    Priority,
    ValueFilter,
)
from lineage_scanner.domain.models import Confidence, DatasetKind

PLUGIN_GROUP = "lineage_scanner.rules"
_log = logging.getLogger(__name__)


class RuleLoadError(ValueError):
    """A rule file is malformed."""


class _CallRuleSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    patterns: list[str] = Field(min_length=1)
    kind: DatasetKind
    mode: ModeStrategy = ModeStrategy.READ
    target: str = "{0}"
    filter: ValueFilter = ValueFilter.ANY
    system: str | None = None
    namespace: str | None = None
    mode_arg: str | None = None
    default_value: str | None = None
    languages: list[str] = Field(default_factory=list)
    vendor: str | None = None
    description: str = ""
    priority: int = Priority.SPECIFIC
    confidence: float = Field(default=Confidence.HIGH, ge=0.0, le=1.0)
    role: str | None = None

    def build(self) -> CallRule:
        data = self.model_dump()
        data["patterns"] = tuple(self.patterns)
        data["languages"] = frozenset(self.languages)
        return CallRule(**data)


class _AssignmentRuleSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    targets: list[str] = Field(min_length=1)
    kind: DatasetKind
    mode: ModeStrategy = ModeStrategy.REFERENCE
    system: str | None = None
    languages: list[str] = Field(default_factory=list)
    description: str = ""
    confidence: float = Field(default=Confidence.HIGH, ge=0.0, le=1.0)

    def build(self) -> AssignmentRule:
        data = self.model_dump()
        data["targets"] = tuple(self.targets)
        data["languages"] = frozenset(self.languages)
        return AssignmentRule(**data)


class _RuleFile(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rules: list[_CallRuleSpec] = Field(default_factory=list)
    assignment_rules: list[_AssignmentRuleSpec] = Field(default_factory=list)


def load_rule_file(path: Path) -> tuple[list[CallRule], list[AssignmentRule]]:
    try:
        raw: Any = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        parsed = _RuleFile.model_validate(raw)
    except (OSError, yaml.YAMLError, ValidationError) as error:
        raise RuleLoadError(f"Invalid rule file {path}: {error}") from error
    return [r.build() for r in parsed.rules], [r.build() for r in parsed.assignment_rules]


def load_plugin_rules() -> tuple[list[CallRule], list[AssignmentRule]]:
    """Rules contributed by installed packages via entry points."""
    call_rules: list[CallRule] = []
    assignment_rules: list[AssignmentRule] = []
    for entry in entry_points(group=PLUGIN_GROUP):
        try:
            provided = entry.load()
            items: Iterable[object] = provided() if callable(provided) else provided
        except Exception:  # noqa: BLE001 - a broken plugin must not break scanning
            _log.warning("Failed to load rule plugin %s", entry.name, exc_info=True)
            continue
        for item in items:
            if isinstance(item, CallRule):
                call_rules.append(item)
            elif isinstance(item, AssignmentRule):
                assignment_rules.append(item)
    return call_rules, assignment_rules


def without_disabled[T: (CallRule, AssignmentRule)](rules: Iterable[T], disabled: Sequence[str]) -> list[T]:
    """Drop rules whose id matches one of the ``disabled`` glob patterns."""
    if not disabled:
        return list(rules)
    return [r for r in rules if not any(fnmatch.fnmatch(r.id, pattern) for pattern in disabled)]
