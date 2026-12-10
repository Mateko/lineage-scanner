"""Built-in rule catalog."""

from __future__ import annotations

from lineage_scanner.analysis.code.rules.catalog import generic, jvm, python, quant, systems, web
from lineage_scanner.analysis.code.rules.model import AssignmentRule, CallRule


def builtin_rules() -> tuple[CallRule, ...]:
    return (*python.RULES, *quant.RULES, *jvm.RULES, *web.RULES, *systems.RULES, *generic.RULES)


def builtin_assignment_rules() -> tuple[AssignmentRule, ...]:
    return python.ASSIGNMENT_RULES


__all__ = ["builtin_assignment_rules", "builtin_rules"]
