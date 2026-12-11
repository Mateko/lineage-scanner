"""Python module names of a repository and resolution of imported names to them.

Repositories rarely make their import root explicit (``src/`` layouts, monorepos with several packages,
scripts importing siblings), so every module is indexed under all suffixes of its dotted path: ``src/quant/
etl/io.py`` answers to ``src.quant.etl.io``, ``quant.etl.io``, ``etl.io`` and ``io``. An import resolves to
the exact module, else to a *unique* suffix match, else - when several modules share the suffix - to the one
closest to the importing module; ties resolve to nothing (precision over recall, as in PyCG).
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Iterable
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
        scored = sorted(((_common_prefix(c, importer), c) for c in candidates), reverse=True)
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


def _common_prefix(left: str, right: str) -> int:
    count = 0
    for a, b in zip(left.split("."), right.split("."), strict=False):
        if a != b:
            break
        count += 1
    return count
