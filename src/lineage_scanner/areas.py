"""The areas of a code base: which data models of Entitix its entities go to, as people decided it.

A scan proposes areas (:mod:`lineage_scanner.exporters.areas`); what the business calls them and where one ends is for
people to say. They say it in :data:`AREAS_FILENAME` at the root of the repository, which ``lineage-scan areas``
writes and every scan follows::

    areas:
      Sales:
        - orders
        - orders API
        - invoice_*          # a pattern; an entity listed by its name goes first
      Staff:
        - users
    systems:                 # optional: areas of other systems than the code base's own
      Billing:
        - Sales

Entities the file does not name go to the area most of their neighbours are in, or to one of their own.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any, Final

import yaml

from lineage_scanner.config import ConfigError

AREAS_FILENAME: Final = ".lineage-areas.yml"
_HEADER: Final = """\
# Areas of the Entitix import file: each one is a data model, with the entities listed below it.
# Rename, merge and split areas, move entities, use patterns (invoice_*). A scan follows this file;
# `lineage-scan areas` adds the entities it does not name yet and leaves the rest as it is.
"""


@dataclass(frozen=True, slots=True)
class AreaPlan:
    areas: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    """By area: names and patterns of its entities."""
    systems: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    """By system: its areas. An area of none belongs to the system of the code base."""

    def __bool__(self) -> bool:
        return bool(self.areas)

    def area_of(self, entity: str) -> str:
        """The area that lists an entity, by its name or else by the first pattern it matches (``""``: none does)."""
        for area, members in self.areas.items():
            if entity in members:
                return area
        return next((a for a, members in self.areas.items() if any(fnmatchcase(entity, m) for m in members)), "")

    def system_of(self, area: str) -> str:
        return next((system for system, areas in self.systems.items() if area in areas), "")

    def extended(self, areas: Mapping[str, Iterable[str]]) -> AreaPlan:
        """This plan with the entities it does not name added to ``areas``."""
        merged = {area: list(members) for area, members in self.areas.items()}
        for area, entities in areas.items():
            added = [e for e in entities if not self.area_of(e)]
            if added:
                merged.setdefault(area, []).extend(added)
        return AreaPlan({area: tuple(members) for area, members in merged.items()}, self.systems)

    @classmethod
    def read(cls, path: Path) -> AreaPlan:
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        except (OSError, UnicodeDecodeError, yaml.YAMLError) as error:
            raise ConfigError(f"Cannot read areas {path}: {error}") from error
        if not isinstance(data, dict) or set(data) - {"areas", "systems"}:
            raise ConfigError(f"Areas {path} must contain `areas` and, optionally, `systems`")
        plan = cls(_lists(data.get("areas"), path, "areas"), _lists(data.get("systems"), path, "systems"))
        unknown = sorted({a for areas in plan.systems.values() for a in areas} - plan.areas.keys())
        if unknown:
            raise ConfigError(f"Areas {path}: `systems` names areas that `areas` does not: {', '.join(unknown)}")
        return plan

    def render(self) -> str:
        data: dict[str, Any] = {"areas": {area: list(members) for area, members in self.areas.items()}}
        if self.systems:
            data["systems"] = {system: list(areas) for system, areas in self.systems.items()}
        return _HEADER + yaml.safe_dump(data, sort_keys=False, allow_unicode=True, width=1000)


def _lists(value: object, path: Path, key: str) -> dict[str, tuple[str, ...]]:
    if value is None:
        return {}
    if not isinstance(value, dict) or not all(v is None or isinstance(v, list) for v in value.values()):
        raise ConfigError(f"Areas {path}: `{key}` must map names to lists of names")
    return {str(name): tuple(str(item) for item in items or ()) for name, items in value.items()}
