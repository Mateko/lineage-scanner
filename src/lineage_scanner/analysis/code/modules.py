"""Python module names of a repository and resolution of imported names to them.

Repositories rarely make their import root explicit (``src/`` layouts, monorepos with several packages,
scripts importing siblings), so every module is indexed under all suffixes of its dotted path: ``src/quant/
etl/io.py`` answers to ``src.quant.etl.io``, ``quant.etl.io``, ``etl.io`` and ``io``. An import resolves to
the exact module, else to a *unique* suffix match, else - when several modules share the suffix - to the one
closest to the importing module; ties resolve to nothing (precision over recall, as in PyCG).
"""

from __future__ import annotations

import ast
import hashlib
from collections import defaultdict, deque
from collections.abc import Iterable, Iterator, Sequence
from pathlib import PurePosixPath
from typing import Final, Protocol

_SUFFIXES: Final = frozenset({".py", ".pyi"})


def module_name(path: str) -> str:
    """``pkg/sub/mod.py`` -> ``pkg.sub.mod``; ``pkg/__init__.py`` -> ``pkg``."""
    pure = PurePosixPath(path.replace("\\", "/"))
    parts = list(pure.with_suffix("").parts) if pure.suffix in _SUFFIXES else list(pure.parts)
    if parts and parts[-1] == "__init__":
        parts.pop()
    return ".".join(part for part in parts if part not in {"", "."})


def is_package(path: str) -> bool:
    """Whether ``path`` is a package's ``__init__`` (relative imports start from the package itself)."""
    return PurePosixPath(path.replace("\\", "/")).stem == "__init__"


def import_aliases(statements: Iterable[ast.AST], module: str = "", *, package: bool = False) -> dict[str, str]:
    """Local names the import statements among ``statements`` bind, mapped to the qualified names they stand for.

    ``import a.b`` binds ``a``, ``import a.b as c`` binds ``c`` to ``a.b``; relative imports are resolved against
    ``module``; star imports bind nothing that is known.
    """
    aliases: dict[str, str] = {}
    for node in statements:
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname:
                    aliases[alias.asname] = alias.name
                else:
                    top = alias.name.split(".", 1)[0]
                    aliases.setdefault(top, top)
        elif isinstance(node, ast.ImportFrom):
            base = resolve_relative(module, node.level, node.module, is_package=package) if node.level else node.module
            for alias in node.names if base else ():
                if alias.name != "*":
                    aliases[alias.asname or alias.name] = f"{base}.{alias.name}"
    return aliases


def statements(body: Iterable[ast.stmt]) -> Iterator[ast.stmt]:
    """The statements of a body and of the bodies nested in them (functions, classes, branches), breadth first as
    :func:`ast.walk` finds them, without their expressions: imports and definitions in a fraction of the time."""
    pending = deque(body)
    while pending:
        statement = pending.popleft()
        yield statement
        for name in ("body", "orelse", "finalbody", "handlers", "cases"):
            for item in getattr(statement, name, ()):
                if isinstance(item, ast.stmt):
                    pending.append(item)
                elif isinstance(item, ast.ExceptHandler | ast.match_case):
                    pending.extend(item.body)


def common_prefix(left: Sequence[str], right: Sequence[str]) -> int:
    """How many leading parts two names (dotted, paths) share."""
    count = 0
    for a, b in zip(left, right, strict=False):
        if a != b:
            break
        count += 1
    return count


def package_of(module: str, *, is_package: bool = False) -> str:
    """The package relative imports of ``module`` start from."""
    return module if is_package else module.rpartition(".")[0]


def resolve_relative(module: str, level: int, target: str | None, *, is_package: bool = False) -> str | None:
    """Absolute name of ``from <'.' * level><target> import ...`` inside ``module``."""
    package = package_of(module, is_package=is_package).split(".") if module else []
    if level - 1 > len(package):
        return None
    base = package[: len(package) - (level - 1)]
    name = ".".join([*base, *(target.split(".") if target else [])])
    return name or None


class ModuleResolver(Protocol):
    """What code analysis needs from the module index."""

    def resolve_callee(self, callee: str, importer: str | None = None) -> str | None: ...


class ModuleIndex:
    """Python modules of the scanned repository (picklable; shipped to worker processes)."""

    __slots__ = ("_by_suffix", "_modules")

    def __init__(self, modules: Iterable[str] = ()) -> None:
        self._modules: frozenset[str] = frozenset()
        self._by_suffix: dict[str, list[str]] = {}
        self._build(modules)

    def _build(self, modules: Iterable[str]) -> None:
        self._modules = frozenset(m for m in modules if m)
        by_suffix: dict[str, list[str]] = defaultdict(list)
        for module in sorted(self._modules):
            parts = module.split(".")
            for start in range(1, len(parts)):
                by_suffix[".".join(parts[start:])].append(module)
        self._by_suffix = dict(by_suffix)

    @classmethod
    def from_paths(cls, paths: Iterable[str]) -> ModuleIndex:
        return cls(module_name(p) for p in paths if PurePosixPath(p).suffix in _SUFFIXES)

    def __len__(self) -> int:
        return len(self._modules)

    def __contains__(self, module: object) -> bool:
        return module in self._modules

    def __getstate__(self) -> tuple[str, ...]:
        return tuple(sorted(self._modules))

    def __setstate__(self, state: tuple[str, ...]) -> None:
        self._build(state)

    @property
    def fingerprint(self) -> str:
        return hashlib.sha256("\n".join(sorted(self._modules)).encode()).hexdigest()[:16]

    def resolve_module(self, dotted: str, importer: str | None = None) -> str | None:
        if dotted in self._modules:
            return dotted
        candidates = self._by_suffix.get(dotted, [])
        if len(candidates) <= 1:
            return candidates[0] if candidates else None
        if importer is None:
            return None
        parts = importer.split(".")
        scored = sorted(((common_prefix(c.split("."), parts), c) for c in candidates), reverse=True)
        return scored[0][1] if scored[0][0] > scored[1][0] else None

    def resolve_callee(self, callee: str, importer: str | None = None) -> str | None:
        """``etl.io.load_prices`` -> ``src.etl.io.load_prices`` when ``etl.io`` is a project module.

        The longest module prefix wins and something must remain after it (the function, ``Class.method``).
        """
        parts = callee.split(".")
        for cut in range(len(parts) - 1, 0, -1):
            module = self.resolve_module(".".join(parts[:cut]), importer)
            if module is not None:
                return f"{module}.{'.'.join(parts[cut:])}"
        return None
