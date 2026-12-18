"""The areas of a code base, proposed from what its processes do.

A data model of a whole application is a wall of boxes; people draw one per area. Which entities belong together is
in the code: the process that changes a table, the API that returns it, the tables its foreign keys name, the module
that declares it, the folder its code is in. These are links of a graph whose
:func:`~lineage_scanner.analysis.communities.communities` are the areas:

* a process is linked with the entities it uses, more with those it changes and with its API: 54 of 69 tables of the
  application this was measured on are changed by one process only;
* two tables are linked by a foreign key, unless most tables refer to it (``users``, ``organizations``): a table
  everything belongs to says nothing of what belongs together;
* tables declared in one module are linked, unless it declares them all;
* entities are linked with what they are about (:class:`_Topics`): the folder most of their code is in, unless it is
  named after a layer (``models``, ``staging``) or holds a good part of the code base, and their name - so that
  ``orders API``, ``stg_orders`` and ``order_items`` meet where no process shows that they belong together.

Migrations are the history of a schema, no area. Where there are more areas than people find their way in, the
smallest join those they are linked with most.

What the plan of people says (:class:`~lineage_scanner.areas.AreaPlan`) is so; entities it does not name join the area
of those they are grouped with. A scan of a few entities is one area, and so are those linked to nothing: the data
model named after the project.
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from itertools import takewhile
from pathlib import PurePosixPath
from typing import Final

from lineage_scanner.analysis.communities import communities
from lineage_scanner.areas import AreaPlan
from lineage_scanner.discovery.files import MIGRATION_DIRS
from lineage_scanner.naming import ACRONYMS, singular, words

_RESOLUTION: Final = 1.6
"""Areas of about five entities rather than twenty: merging two in the plan is easier than splitting one."""
_READABLE: Final = 20
"""Entities a single diagram shows well."""
_USES, _CHANGES, _REFERENCES, _DECLARES, _FLOWS = 1, 3, 2, 3, 1
_LOCATED, _NAMED, _PREFIXED = 3, 3, 2
_AREA: Final = 30
_SHARE: Final = 6
"""A folder of more entities than that, and than this part of them all, is a part of the code base, not an area. So is
one of half of them."""
_AREAS: Final = 40
"""Data models people find their way in."""
_LAYERS: Final = frozenset({
    "adapter", "adapters", "api", "apis", "app", "application", "apps", "backend", "base", "bin", "client",
    "clients", "cmd", "com", "command", "commands", "common", "component", "components", "config", "configs",
    "controller", "controllers", "core", "dag", "dags", "data", "database", "databases", "db", "dbt", "ddl",
    "definition", "deploy", "dml", "docs", "domain", "domains", "endpoint", "endpoints", "entities", "entity",
    "etl", "example", "examples", "ext", "extension", "extensions", "frontend", "function", "functions",
    "graphql", "handler", "handlers", "helper", "helpers", "hook", "hooks", "infra", "infrastructure", "int",
    "integration", "integrations", "interface", "interfaces", "intermediate", "internal", "io", "java", "job",
    "jobs", "kit", "kotlin", "lambda", "lambdas", "lib", "libs", "macro", "macros", "main", "mart", "marts",
    "model", "models", "module", "modules", "mutation", "mutations", "net", "notebook", "notebooks", "org",
    "package", "packages", "page", "pages", "pipeline", "pipelines", "pkg", "platform", "plugin", "plugins",
    "public", "queries", "query", "raw", "repositories", "repository", "resource", "resources", "rest", "route",
    "router", "routers", "routes", "runbooks", "schema", "schemas", "script", "scripts", "seed", "seeds",
    "serializers", "server", "service", "services", "shared", "source", "sources", "sql", "src", "staging",
    "static", "stg", "store", "stores", "tables", "task", "tasks", "tools", "types", "ui", "util", "utils", "v1",
    "v2", "v3", "version", "versions", "view", "views", "warehouse", "web", "webapp", "worker", "workers",
    "workflows",
})  # fmt: skip
"""Folders named after how the code is organised, not after what it is about."""
_PREFIX: Final = re.compile(
    r"^(?:raw|src|stg|staging|int|base|dim|fct|fact|mart|rpt|agg|tmp|vw?|assoc|bridge)_(?=\w)", re.I
)
"""What the names of tables begin with to say their layer or role."""
_MODULE: Final = 10
"""Tables a module declares at most to be about one thing."""


@dataclass(slots=True)
class Material:
    """What links the entities of a scan, by their names."""

    entities: Collection[str]
    uses: Counter[tuple[str, str]] = field(default_factory=Counter)
    """``(process, entity)``: in how many mappings."""
    changes: set[tuple[str, str]] = field(default_factory=set)
    """``(process, entity)`` the process writes, updates or deletes, or is the API of."""
    flows: set[tuple[str, str]] = field(default_factory=set)
    references: set[tuple[str, str]] = field(default_factory=set)
    """Foreign keys: ``(table, table it refers to)``."""
    modules: Mapping[str, str] = field(default_factory=dict)
    """By table: the file that declares it."""
    folders: Counter[tuple[str, str]] = field(default_factory=Counter)
    """``(entity, folder)``: how much the files of the folder have to do with the entity (:func:`folders`)."""
    titles: Mapping[str, str] = field(default_factory=dict)
    """By process: what an area around it is called."""
    apis: Mapping[str, str] = field(default_factory=dict)
    """By process: the API whose requests it handles."""

    def weight(self, process: str, entity: str) -> int:
        return _USES + (_CHANGES if (process, entity) in self.changes else 0)


@dataclass(frozen=True, slots=True)
class Areas:
    entities: Mapping[str, str]
    """By entity: its area."""
    processes: Mapping[str, str]
    """By process: its area."""
    uses: Collection[tuple[str, str]] = ()

    def shown_in(self, entity: str) -> list[str]:
        """The areas an entity is shown in: its own, then those whose processes use it."""
        own = self.entities[entity]
        others = {self.processes[p] for p, e in self.uses if e == entity and p in self.processes}
        return [own, *sorted(others - {own})]

    @property
    def names(self) -> list[str]:
        return sorted({*self.entities.values(), *self.processes.values()})


def divided(material: Material, project: str, plan: AreaPlan) -> Areas:
    """The area of every entity and process; ``project`` names the one of what belongs to none."""
    if not plan and len(material.entities) <= _READABLE:
        area = dict.fromkeys(material.entities, project)
    else:
        topics = _Topics.of(material)
        area = _planned(_groups(material, topics), material, topics, project, plan)
        if not plan and len(set(area.values()) - {project}) < 2:
            area = dict.fromkeys(material.entities, project)
    processes = {process: _process_area(process, material, area) or project for process in material.titles}
    return Areas(area, processes, material.uses.keys())


def folders(path: str) -> Iterator[str]:
    """The folders that say what a file is about: ``shop`` and ``orders`` of ``shop/orders/models/row.py``.

    Migrations say it by the folder they are in (``orders/migrations/0007_tax.py``), not by those below.
    """
    above = takewhile(lambda folder: folder.lower() not in MIGRATION_DIRS, PurePosixPath(path).parts[:-1])
    telling = (f for f in above if f.lower() not in _LAYERS and not f.startswith(".") and words(f))
    yield from dict.fromkeys(telling)


def _topic(name: str) -> str:
    """What a name is about, however it is written: ``stg_orders`` and ``Order`` are about ``order``."""
    return " ".join(singular(word) for word in words(_PREFIX.sub("", name)))


def _groups(material: Material, topics: _Topics) -> list[tuple[list[str], list[str]]]:
    """The entities and the processes of each community, the largest first."""
    entities = {f"entity {name}": name for name in material.entities}
    processes = {f"process {name}": name for name in material.titles}
    links = _links(material, topics)
    nodes = {*entities, *processes, *(node for link in links for node in link)}
    group = _joined(communities(nodes, links, _RESOLUTION), links, entities)
    members: dict[str, tuple[list[str], list[str]]] = defaultdict(lambda: ([], []))
    for node, name in sorted(group.items()):
        if node in entities:
            members[name][0].append(entities[node])
        elif node in processes:
            members[name][1].append(processes[node])
    return sorted((m for m in members.values() if m[0]), key=lambda m: (-len(m[0]), m[0]))


def _joined(group: dict[str, str], links: Mapping[tuple[str, str], int], entities: Collection[str]) -> dict[str, str]:
    """``group`` without those of one entity (an API and its process) and, beyond :data:`_AREAS`, the smallest ones.

    Each joins the group it is linked with most. Of more areas than that, those linked with no other fall apart.
    """
    size = Counter(name for node, name in group.items() if node in entities)
    between: dict[str, Counter[str]] = defaultdict(Counter)
    for (a, b), weight in links.items():
        if group[a] != group[b]:
            between[group[a]][group[b]] += weight
            between[group[b]][group[a]] += weight
    into = {name: name for name in group.values()}
    apart: set[str] = set()
    while True:
        name = min((n for n in size if n not in apart), key=lambda n: (size[n], n), default="")
        if not name or (size[name] > 1 and len(size) - len(apart) <= _AREAS):
            break
        linked = between.pop(name, Counter())
        if not linked:
            apart.add(name)
            continue
        nearest = min(linked, key=lambda n: (-linked[n], n))
        size[nearest] += size.pop(name)
        into = {own: nearest if target == name else target for own, target in into.items()}
        for other, weight in linked.items():
            del between[other][name]
            if other != nearest:
                between[other][nearest] += weight
                between[nearest][other] += weight
    return {node: node if into[name] in apart else into[name] for node, name in group.items()}


@dataclass(frozen=True, slots=True)
class _Topics:
    """What entities are about: the folder they have most to do with, their name, the name theirs begins with."""

    links: Counter[tuple[str, str]]
    """``(entity, topic)``, for topics of more than one entity."""
    labels: Mapping[str, str]
    """The names of the topics as the code base mostly writes them."""

    @classmethod
    def of(cls, material: Material) -> _Topics:
        spelled: dict[str, Counter[str]] = defaultdict(Counter)
        votes: Counter[tuple[str, str]] = Counter()
        for (entity, folder), count in material.folders.items():
            votes[entity, _topic(folder)] += count
            spelled[_topic(folder)][folder] += 1
        named: dict[str, str] = {}
        for entity in material.entities:
            subject = _subject(entity)
            if topic := _topic(subject):
                named[entity] = topic
                spelled[topic][_PREFIX.sub("", subject)] += 1
        most = min(max(_AREA, len(material.entities) // _SHARE), len(material.entities) // 2)
        size = Counter(topic for _, topic in votes)
        located: dict[str, str] = {}
        for (entity, topic), _ in sorted(votes.items(), key=lambda v: (-v[1], size[v[0][1]], v[0])):
            if topic and size[topic] <= most:
                located.setdefault(entity, topic)
        known = {*located.values(), *named.values()}
        found: Counter[tuple[str, str]] = Counter()
        for entity, topic in located.items():
            found[entity, topic] += _LOCATED
        for entity, topic in named.items():
            found[entity, topic] += _NAMED
            parts = topic.split()
            prefix = next((p for n in range(len(parts) - 1, 0, -1) if (p := " ".join(parts[:n])) in known), "")
            if prefix:
                found[entity, prefix] += _PREFIXED
        members = Counter(topic for _, topic in found)
        links = Counter({link: weight for link, weight in found.items() if 1 < members[link[1]] <= most})
        labels = {topic: min(names, key=lambda n: (-names[n], -len(n), n)) for topic, names in spelled.items()}
        return cls(links, labels)

    def of_most(self, entities: Collection[str]) -> list[str]:
        """What a third of ``entities`` or more are about, the topics of most of them first."""
        found = Counter(topic for entity, topic in self.links if entity in entities)
        telling = (t for t, count in found.items() if 3 * count >= len(entities))
        return [_label(self.labels[t]) for t in sorted(telling, key=lambda t: (-found[t], t))]


def _subject(entity: str) -> str:
    """The part of an entity's name that says what it is about: ``order_items`` of ``sales.order_items``."""
    name = entity.partition(" · ")[0].removesuffix(" API")
    return "" if "/" in name or "{" in name else name.rpartition(".")[2]


def _label(name: str) -> str:
    """A name as a title; a word that cannot be spoken is an abbreviation: ``gtfs_rt_v2`` is *GTFS RT v2*."""
    parts = re.split(r"[\W_]+|(?<=[a-z])(?=[A-Z])", name)
    unspoken = {w for w in parts if w.lower() in ACRONYMS or (w.isalpha() and not set(w.lower()) & set("aeiouy"))}
    label = " ".join(w.upper() if w in unspoken else w.lower() for w in parts if w)
    return label[:1].upper() + label[1:]


def _links(material: Material, topics: _Topics) -> Counter[tuple[str, str]]:
    links: Counter[tuple[str, str]] = Counter()
    for process, entity in material.uses:
        if process in material.titles:
            links[f"process {process}", f"entity {entity}"] = material.weight(process, entity)
    for source, target in material.flows:
        links[f"entity {source}", f"entity {target}"] += _FLOWS
    referred = Counter(target for _, target in material.references)
    common = {t for t, count in referred.items() if count > max(4, len(material.modules) // 10)}
    for source, target in material.references:
        if target not in common:
            links[f"entity {source}", f"entity {target}"] += _REFERENCES
    size = Counter(material.modules.values())
    for entity, module in material.modules.items():
        if 1 < size[module] <= _MODULE:
            links[f"entity {entity}", f"module {module}"] += _DECLARES
    for (entity, topic), weight in topics.links.items():
        links[f"entity {entity}", f"topic {topic}"] += weight
    return links


def _planned(
    groups: Iterable[tuple[list[str], list[str]]], material: Material, topics: _Topics, project: str, plan: AreaPlan
) -> dict[str, str]:
    """The area of every entity: the planned one, else the one most of its group is planned in, else its group's."""
    area: dict[str, str] = {}
    taken = {name.lower() for name in (project, *plan.areas)}
    for entities, processes in groups:
        planned = {e: a for e in entities if (a := plan.area_of(e))}
        if planned:
            rest = min(Counter(planned.values()).items(), key=lambda found: (-found[1], found[0]))[0]
        elif len(entities) == 1:
            rest = project
        else:
            rest = _title(entities, processes, material, topics, taken)
            taken.add(rest.lower())
        area.update({e: planned.get(e, rest) for e in entities})
    return area


def _title(
    entities: list[str], processes: list[str], material: Material, topics: _Topics, taken: Collection[str]
) -> str:
    """What a group is called: after the API most is done with, what it is about, the process that does most in it."""
    done = {p: sum(material.weight(p, e) * material.uses[p, e] for e in entities) for p in processes}
    active = sorted(done, key=lambda p: (-done[p], p))
    candidates = [material.titles[p] for p in active if p in material.apis]
    candidates += topics.of_most(entities)
    candidates += [material.titles[p] for p in active if p not in material.apis]
    candidates += [_label(PurePosixPath(material.modules[e]).stem) for e in entities if e in material.modules]
    return next(t for t in (*candidates, *entities, " and ".join(entities)) if t.lower() not in taken)


def _process_area(process: str, material: Material, area: Mapping[str, str]) -> str:
    """The area of a process: of its API, else the one it does most in (``""``: it uses no entity)."""
    api = material.apis.get(process, "")
    if api in area:
        return area[api]
    done: Counter[str] = Counter()
    for (name, entity), times in material.uses.items():
        if name == process:
            done[area[entity]] += material.weight(process, entity) * times
    return min(done, key=lambda a: (-done[a], a), default="")
