"""What Python modules declare - classes, routers, models -, found by the names other modules use for it.

A name is written as its module imports it: ``User`` after ``from app.models import User`` stands for
``app.models.User``, which the package ``app.models`` may re-export from ``app.models.user``. :class:`Declarations`
follows such names; :class:`PythonModule` is a parsed module with its imports, :class:`DeclaredClass` a class of one.
"""

from __future__ import annotations

import ast
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Final

from lineage_scanner.analysis.code.modules import ModuleIndex, import_aliases, is_package, module_name, statements
from lineage_scanner.analysis.code.python_source import parse_python

_MAX_HOPS: Final = 8
_PARSED: ContextVar[dict[tuple[str, str], PythonModule | None] | None] = ContextVar("parsed", default=None)


@contextmanager
def shared_parses() -> Iterator[None]:
    """Modules parsed while it is open are parsed once: the pre-passes of a scan read many of the same ones."""
    token = _PARSED.set({})
    try:
        yield
    finally:
        _PARSED.reset(token)


@dataclass(frozen=True, slots=True, eq=False)
class PythonModule:
    path: str
    name: str
    tree: ast.Module
    aliases: Mapping[str, str]
    """Local names the imports bind -> the qualified names they stand for."""
    source: str = ""

    @classmethod
    def parse(cls, path: str, source: str) -> PythonModule | None:
        """The module ``source`` is (``None``: it is no Python this interpreter reads)."""
        parsed = _PARSED.get()
        if parsed is None:
            return cls._parse(path, source)
        key = (path, source)
        if key not in parsed:
            parsed[key] = cls._parse(path, source)
        return parsed[key]

    @classmethod
    def _parse(cls, path: str, source: str) -> PythonModule | None:
        try:
            tree = parse_python(source)
        except (SyntaxError, ValueError, RecursionError, MemoryError):
            return None
        name = module_name(path)
        return cls(path, name, tree, import_aliases(statements(tree.body), name, package=is_package(path)), source)

    @property
    def exports(self) -> Iterator[tuple[str, str]]:
        """``(qualified name, what it stands for)`` of the names a package re-exports."""
        if is_package(self.path):
            yield from ((f"{self.name}.{alias}", target) for alias, target in self.aliases.items())

    def qualified(self, node: ast.expr) -> str:
        """A dotted name with the imports of the module resolved (``""``: ``node`` is no name)."""
        head, separator, rest = dotted(node).partition(".")
        return f"{self.aliases.get(head, head)}{separator}{rest}"


@dataclass(frozen=True, slots=True, eq=False)
class DeclaredClass:
    module: PythonModule
    node: ast.ClassDef

    @property
    def name(self) -> str:
        return f"{self.module.name}.{self.node.name}"

    @property
    def bases(self) -> list[str]:
        """The qualified names of its bases, as far as the module says."""
        return [name for base in self.node.bases if (name := self.module.qualified(base))]


class Declarations[T](Mapping[str, T]):
    """Declarations of a repository by qualified name (picklable)."""

    __slots__ = ("_by_last", "_exports", "_found", "_modules")

    def __init__(self, found: Mapping[str, T], modules: ModuleIndex, exports: Mapping[str, str]) -> None:
        self._found = found
        self._modules = modules
        self._exports = exports
        self._by_last: dict[str, list[str]] = defaultdict(list)
        for name in found:
            self._by_last[name.rpartition(".")[2]].append(name)

    def __getitem__(self, name: str) -> T:
        return self._found[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._found)

    def __len__(self) -> int:
        return len(self._found)

    def find(self, name: str, importer: str) -> T | None:
        """The declaration ``name`` stands for in the module ``importer``."""
        found = self.resolve(name, importer)
        return self._found[found] if found is not None else None

    def resolve(self, name: str, importer: str) -> str | None:
        """The qualified name of what ``name`` stands for in ``importer``, through the packages re-exporting it."""
        if not name:
            return None
        for _ in range(_MAX_HOPS):
            local = f"{importer}.{name}"
            if local in self._found:
                return local
            if name in self._found:  # a qualified name: a declaration of no module of the repository too
                return name
            resolved = self._modules.resolve_callee(name, importer)
            if resolved is None:  # a package not read (it only re-exports): the one class of that name inside it
                return self._within(name) if "." in name else None
            if resolved in self._found:
                return resolved
            target = self._exports.get(resolved)
            if target is None:
                return self._within(resolved)
            name, importer = target, resolved.rpartition(".")[0]
        return None

    def _within(self, name: str) -> str | None:
        """The one declaration of that name in a module of the package it is imported from (``import *``)."""
        package, _, last = name.rpartition(".")
        named = self._by_last.get(last, ())
        inside = [found for found in named if found.startswith(f"{package}.")]
        if not inside:  # a package as a module names it: the end of its qualified name (dcim.models of netbox.dcim)
            inside = [found for found in named if f".{package}." in f".{found}"]
        return inside[0] if len(inside) == 1 else None


def class_declarations(
    modules: Iterable[PythonModule], index: ModuleIndex | None = None
) -> Declarations[DeclaredClass]:
    """The classes of ``modules``; those of a module's top level before others of the same name."""
    modules = list(modules)
    classes: dict[str, DeclaredClass] = {}
    for module in modules:
        for node in statements(module.tree.body):
            if isinstance(node, ast.ClassDef):
                found = DeclaredClass(module, node)
                classes.setdefault(found.name, found)
    exports = {name: target for module in modules for name, target in module.exports}
    return Declarations(classes, index or ModuleIndex(m.name for m in modules), exports)


def dotted(node: ast.expr) -> str:
    """``a.b.c`` of a name or an attribute of one (``""``: anything else)."""
    if isinstance(node, ast.Attribute):
        owner = dotted(node.value)
        return f"{owner}.{node.attr}" if owner else ""
    return node.id if isinstance(node, ast.Name) else ""


def last(node: ast.expr) -> str:
    """The last part of a dotted name (``sa.String`` is ``String``); ``""`` for anything else."""
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Constant) and isinstance(node.value, str):  # a forward reference
        return node.value
    return ""


def string(node: ast.expr | None) -> str:
    """The text of a string constant (``""``: ``node`` is none)."""
    return node.value.strip() if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""


def flag(node: ast.expr | None) -> bool | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, bool) else None


def keywords(call: ast.Call) -> dict[str, ast.expr]:
    return {k.arg: k.value for k in call.keywords if k.arg}


def assigned(body: Iterable[ast.stmt], name: str) -> ast.expr | None:
    """What the statements of a body assign to ``name``."""
    for statement in body:
        targets = statement.targets if isinstance(statement, ast.Assign) else []
        if isinstance(statement, ast.AnnAssign):
            targets = [statement.target]
        if any(isinstance(t, ast.Name) and t.id == name for t in targets):
            assert isinstance(statement, ast.Assign | ast.AnnAssign)
            return statement.value
    return None
