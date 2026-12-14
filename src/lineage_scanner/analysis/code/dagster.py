"""Dagster definitions: software-defined assets and op jobs.

An ``@asset`` is a task of its asset group (``group_name``, else ``default``) named by its asset key - ``key``, or
``key_prefix`` + ``name`` / the function name, joined with ``/`` as Dagster displays it. It writes the dataset
``dagster://<key>`` and reads its upstream assets: parameters (an input is the asset named like the parameter,
or the one ``ins={"p": AssetIn(key=...)}`` maps it to; contexts, resources and configs are not inputs) and
``deps=[...]`` (asset functions, ``AssetKey``, ``AssetSpec`` / ``AssetDep``, strings). A ``@multi_asset`` writes
every key of its ``outs`` / ``specs``. Ops called in a ``@job`` / ``@graph`` body are that job's tasks, ordered by
the results passed between them. The code inside an asset or op function belongs to it.
"""

from __future__ import annotations

import ast
from collections import defaultdict
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Final

from lineage_scanner.analysis.code.orchestration import (
    AssetRef,
    Dag,
    Task,
    decorated_span,
    decorator_of,
    dotted_name,
    keyword,
    passed_results,
    string,
)

FRAMEWORK: Final = "dagster"
NAMESPACE: Final = "dagster"
_ASSETS: Final = ("asset", "multi_asset", "graph_asset")
_NOT_INPUTS: Final = ("Context", "Resource", "Config", "ConfigurableResource")
type _Function = ast.FunctionDef | ast.AsyncFunctionDef


@dataclass(frozen=True, slots=True)
class _Asset:
    function: _Function
    keys: tuple[str, ...]
    upstream: tuple[str, ...]
    group: str


def parse_definitions(tree: ast.Module) -> tuple[Dag, ...]:
    functions = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)}
    assets = {name: asset for name, f in functions.items() if (asset := _asset(f, functions)) is not None}
    return (*_groups(assets), *_jobs(functions))


# ------------------------------------------------------------------ assets


def _key(node: ast.expr | None) -> str:
    """An asset key: ``"a/b"``, ``["a", "b"]``, ``AssetKey([...])``, ``AssetSpec("a")`` / ``AssetDep("a")``."""
    if node is None:
        return ""
    if isinstance(node, ast.List | ast.Tuple):
        parts = [string(item) for item in node.elts]
        return "/".join(parts) if all(parts) else ""
    if isinstance(node, ast.Call):
        callee = dotted_name(node.func).rsplit(".", 1)[-1]
        if callee in {"AssetKey", "AssetSpec", "AssetDep", "AssetIn", "SourceAsset", "AssetOut"}:
            return _key(keyword(node, "key")) or _key(node.args[0] if node.args else None)
        return ""
    return string(node)


def _prefixed(prefix: ast.expr | None, name: str) -> str:
    prefix_key = _key(prefix)
    return f"{prefix_key}/{name}" if prefix_key else name


def _asset(function: _Function, functions: dict[str, _Function]) -> _Asset | None:
    decorator = decorator_of(function, *_ASSETS)
    if decorator is None:
        return None
    call = decorator if isinstance(decorator, ast.Call) else None
    kind = dotted_name(decorator).rsplit(".", 1)[-1]
    group = (string(keyword(call, "group_name")) if call else "") or "default"
    keys = _outputs(function, call) if kind == "multi_asset" else [_single_key(function, call)]
    upstream = [*_inputs(function, call), *_deps(keyword(call, "deps") if call else None, functions)]
    if call is not None:
        for spec in _list(keyword(call, "specs")):
            upstream.extend(_deps(keyword(spec, "deps") if isinstance(spec, ast.Call) else None, functions))
    return _Asset(function, tuple(k for k in keys if k), tuple(dict.fromkeys(u for u in upstream if u)), group)


def _single_key(function: _Function, call: ast.Call | None) -> str:
    if call is None:
        return function.name
    if keyword(call, "key") is not None:
        return _key(keyword(call, "key"))
    return _prefixed(keyword(call, "key_prefix"), string(keyword(call, "name")) or function.name)


def _outputs(function: _Function, call: ast.Call | None) -> list[str]:
    keys: list[str] = []
    outs = keyword(call, "outs") if call else None
    if isinstance(outs, ast.Dict):
        for name, out in zip(outs.keys, outs.values, strict=True):
            prefix = keyword(out, "key_prefix") if isinstance(out, ast.Call) else None
            key = _key(keyword(out, "key")) if isinstance(out, ast.Call) else ""
            keys.append(key or _prefixed(prefix, string(name)))
    keys.extend(_key(spec) for spec in _list(keyword(call, "specs") if call else None))
    return keys or [function.name]


def _inputs(function: _Function, call: ast.Call | None) -> Iterator[str]:
    ins = keyword(call, "ins") if call else None
    mapped = {string(k): v for k, v in zip(ins.keys, ins.values, strict=True)} if isinstance(ins, ast.Dict) else {}
    arguments = [*function.args.posonlyargs, *function.args.args, *function.args.kwonlyargs]
    for argument in arguments:
        annotation = dotted_name(argument.annotation) if argument.annotation is not None else ""
        if argument.arg in {"context", "self"} or annotation.endswith(_NOT_INPUTS):
            continue
        target = mapped.get(argument.arg)
        if isinstance(target, ast.Call):
            yield _key(keyword(target, "key")) or _prefixed(keyword(target, "key_prefix"), argument.arg)
        else:
            yield argument.arg


def _deps(node: ast.expr | None, functions: dict[str, _Function]) -> Iterator[str]:
    for item in _list(node):
        if isinstance(item, ast.Name) and item.id in functions:  # an asset function
            asset = _asset(functions[item.id], {})
            yield from asset.keys if asset is not None else ()
        else:
            yield _key(item)


def _list(node: ast.expr | None) -> list[ast.expr]:
    return list(node.elts) if isinstance(node, ast.List | ast.Tuple) else []


def _groups(assets: dict[str, _Asset]) -> Iterator[Dag]:
    by_group: dict[str, list[_Asset]] = defaultdict(list)
    for asset in assets.values():
        by_group[asset.group].append(asset)
    for group, members in by_group.items():
        local = {key: asset for asset in members for key in asset.keys}
        tasks = []
        for asset in members:
            line = asset.function.lineno
            upstream_tasks = sorted({local[u].keys[0] for u in asset.upstream if u in local} - {asset.keys[0]})
            tasks.append(Task(
                asset.keys[0], (decorated_span(asset.function),), tuple(upstream_tasks),
                inlets=tuple(AssetRef(key, line, NAMESPACE) for key in asset.upstream),
                outlets=tuple(AssetRef(key, line, NAMESPACE) for key in asset.keys),
            ))  # fmt: skip
        yield Dag(group, (), tuple(tasks), framework=FRAMEWORK)


# ------------------------------------------------------------------ op jobs


def _jobs(functions: dict[str, _Function]) -> Iterator[Dag]:
    ops = {name: f for name, f in functions.items() if decorator_of(f, "op") is not None}
    for function in functions.values():
        decorator = decorator_of(function, "job", "graph")
        if decorator is None:
            continue
        name = (string(keyword(decorator, "name")) if isinstance(decorator, ast.Call) else "") or function.name
        task_of, spans = _resolver(ops)
        upstream = passed_results(function.body, task_of)
        tasks = tuple(Task(op, (decorated_span(spans[op]),), tuple(sorted(after))) for op, after in upstream.items())
        yield Dag(name, (decorated_span(function),), tasks, framework=FRAMEWORK)


def _resolver(ops: dict[str, _Function]) -> tuple[Callable[[ast.Call], str | None], dict[str, _Function]]:
    """Names the op a call runs (``op()``, ``op.alias("name")()``)."""
    spans: dict[str, _Function] = {}

    def task_of(call: ast.Call) -> str | None:
        func, alias = call.func, ""
        if isinstance(func, ast.Call) and isinstance(func.func, ast.Attribute) and func.func.attr == "alias":
            alias = string(func.args[0] if func.args else None)
            func = func.func.value
        if not isinstance(func, ast.Name) or func.id not in ops:
            return None
        op = ops[func.id]
        found = decorator_of(op, "op")
        op_name = alias or (string(keyword(found, "name")) if isinstance(found, ast.Call) else "") or op.name
        spans[op_name] = op
        return op_name

    return task_of, spans
