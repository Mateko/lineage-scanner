"""Alembic migrations: the revisions of a migration environment as the tasks of one workflow.

A module that assigns ``revision`` (and ``down_revision``) at module level and imports ``alembic`` is a revision of
the environment its ``versions`` directory belongs to (``backend/alembic``). The environment is the workflow,
titled *Database migrations*; the revision is a task named by its id, after the revisions it revises
(``down_revision``, several for a merge), titled with its message - the first line of the module docstring,
which ``alembic revision -m`` writes. The whole module is the task: what its ``upgrade`` and its ``downgrade`` do
to data, the migration does.
"""

from __future__ import annotations

import ast
from pathlib import PurePosixPath
from typing import Final

from lineage_scanner.analysis.code.orchestration import Dag, Task

FRAMEWORK: Final = "alembic"
TITLE: Final = "Database migrations"
_MAX_TITLE: Final = 120


def parse_migrations(tree: ast.Module, path: str) -> tuple[Dag, ...]:
    """The revision a module is, as the one task of its environment's workflow; ``()`` for any other module."""
    assigned = _assigned(tree)
    revision = assigned.get("revision")
    if not isinstance(revision, str) or not revision or not _imports_alembic(tree):
        return ()
    down = assigned.get("down_revision")
    upstream = (down,) if isinstance(down, str) else tuple(down) if isinstance(down, tuple) else ()
    directory = PurePosixPath(path).parent
    environment = directory.parent if directory.name == "versions" else directory
    end = max((getattr(node, "end_lineno", 0) or 0 for node in tree.body), default=1)
    task = Task(revision, ((1, end),), tuple(u for u in upstream if u), title=_message(tree))
    return (Dag(environment.as_posix() or FRAMEWORK, (), (task,), framework=FRAMEWORK, title=TITLE),)


def _assigned(tree: ast.Module) -> dict[str, str | tuple[str, ...] | None]:
    """Module-level ``name = "..."`` (or a tuple of strings, or ``None``) assignments."""
    found: dict[str, str | tuple[str, ...] | None] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target, value = node.targets[0], node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            target, value = node.target, node.value
        else:
            continue
        if isinstance(target, ast.Name):
            found[target.id] = _value(value)
    return found


def _value(node: ast.expr) -> str | tuple[str, ...] | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Tuple | ast.List):
        return tuple(e.value for e in node.elts if isinstance(e, ast.Constant) and isinstance(e.value, str))
    return None


def _imports_alembic(tree: ast.Module) -> bool:
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and (node.module or "").split(".", 1)[0] == "alembic":
            return True
        if isinstance(node, ast.Import) and any(a.name.split(".", 1)[0] == "alembic" for a in node.names):
            return True
    return False


def _message(tree: ast.Module) -> str:
    """The message of a revision: the first line of its docstring, unless that only repeats its id."""
    docstring = ast.get_docstring(tree) or ""
    line = next((line.strip() for line in docstring.splitlines() if line.strip()), "")
    if not line or line.lower().startswith(("revision id", "revises")):
        return ""
    return line if len(line) <= _MAX_TITLE else line[: _MAX_TITLE - 1].rstrip() + "…"
