"""Prefect flows: tasks, the order data imposes on them, and the code each task runs.

A ``@flow`` is a workflow named like Prefect names it (``name=``, else the function name with ``_`` replaced by
``-``); the ``@task`` functions it calls - directly, with ``.submit()`` / ``.map()`` or through
``.with_options(name=...)`` - are its tasks (``name=``, else the function name). A task is upstream of another
when its result is passed on, directly or through variables, or listed in ``wait_for``. The body of a task
function belongs to the task; the rest of the flow body to the flow.
"""

from __future__ import annotations

import ast
from collections.abc import Callable, Iterator
from typing import Final

from lineage_scanner.analysis.code.orchestration import (
    Dag,
    Task,
    decorated_span,
    decorator_of,
    keyword,
    passed_results,
    string,
)

FRAMEWORK: Final = "prefect"
type _Function = ast.FunctionDef | ast.AsyncFunctionDef


def parse_flows(tree: ast.Module) -> tuple[Dag, ...]:
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)}
    tasks = {name: f for name, f in functions.items() if decorator_of(f, "task") is not None}
    return tuple(_flows(functions, tasks))


def _name(function: _Function, decorator: str, default: str) -> str:
    found = decorator_of(function, decorator)
    return (string(keyword(found, "name")) if isinstance(found, ast.Call) else "") or default


def _flows(functions: dict[str, _Function], tasks: dict[str, _Function]) -> Iterator[Dag]:
    for function in functions.values():
        if decorator_of(function, "flow") is None:
            continue
        task_of, spans = _resolver(tasks)
        upstream = passed_results(function.body, task_of)
        yield Dag(
            _name(function, "flow", function.name.replace("_", "-")),
            (decorated_span(function),),
            tuple(Task(name, (decorated_span(spans[name]),), tuple(sorted(after))) for name, after in upstream.items()),
            framework=FRAMEWORK,
        )


def _resolver(tasks: dict[str, _Function]) -> tuple[Callable[[ast.Call], str | None], dict[str, _Function]]:
    """Names the task a call runs (``t()``, ``t.submit()``, ``t.map()``, ``t.with_options(name=...)()``)."""
    spans: dict[str, _Function] = {}

    def task_of(call: ast.Call) -> str | None:
        func, override = call.func, ""
        if isinstance(func, ast.Call) and isinstance(func.func, ast.Attribute) and func.func.attr == "with_options":
            override, func = string(keyword(func, "name")), func.func.value
        if isinstance(func, ast.Attribute) and func.attr in {"submit", "map", "delay"}:
            func = func.value
        if not isinstance(func, ast.Name) or func.id not in tasks:
            return None
        task = tasks[func.id]
        name = override or _name(task, "task", task.name)
        spans[name] = task
        return name

    return task_of, spans
