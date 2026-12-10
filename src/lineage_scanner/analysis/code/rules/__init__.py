"""Declarative detection rules and the matching engine."""

from lineage_scanner.analysis.code.rules.catalog import builtin_assignment_rules, builtin_rules
from lineage_scanner.analysis.code.rules.engine import ResolvedTarget, RuleEngine, RuleMatch
from lineage_scanner.analysis.code.rules.loader import (
    RuleLoadError,
    load_plugin_rules,
    load_rule_file,
    without_disabled,
)
from lineage_scanner.analysis.code.rules.model import (
    AssignmentRule,
    CallRule,
    ModeStrategy,
    Priority,
    ValueFilter,
)

__all__ = [
    "AssignmentRule",
    "CallRule",
    "ModeStrategy",
    "Priority",
    "ResolvedTarget",
    "RuleEngine",
    "RuleLoadError",
    "RuleMatch",
    "ValueFilter",
    "builtin_assignment_rules",
    "builtin_rules",
    "load_plugin_rules",
    "load_rule_file",
    "without_disabled",
]
