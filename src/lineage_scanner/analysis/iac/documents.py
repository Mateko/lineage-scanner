"""Structured documents (YAML / JSON) and helpers to navigate them.

YAML is loaded with :class:`TolerantLoader`, which keeps unknown local tags - CloudFormation ``!Ref``,
Ansible ``!vault`` - as :class:`Tagged` nodes instead of failing on them.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any

import yaml


@dataclass(frozen=True, slots=True)
class Tagged:
    """A YAML node with a local tag - CloudFormation ``!Ref``, Ansible ``!vault`` ..."""

    tag: str
    value: Any


class TolerantLoader(yaml.SafeLoader):
    """SafeLoader that keeps unknown local tags as :class:`Tagged`."""


def _construct_unknown(loader: yaml.SafeLoader, suffix: str, node: yaml.Node) -> Any:
    value: Any = None
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    elif isinstance(node, yaml.MappingNode):
        value = loader.construct_mapping(node, deep=True)
    return Tagged(f"!{suffix}", value)


TolerantLoader.add_multi_constructor("!", _construct_unknown)


def load_documents(content: str, *, json_text: bool = False) -> list[Any]:
    """The documents of a YAML stream (or one JSON document); ``[]`` when the text does not parse."""
    try:
        if json_text:
            return [json.loads(content)]
        return [doc for doc in yaml.load_all(content, Loader=TolerantLoader) if doc is not None]
    except (yaml.YAMLError, ValueError, RecursionError):
        return []


def plain(node: object) -> Any:
    """``node`` without YAML tags: what a tag-unaware reader sees."""
    if isinstance(node, Tagged):
        return plain(node.value)
    if isinstance(node, Mapping):
        return {key: plain(value) for key, value in node.items()}
    if isinstance(node, list):
        return [plain(item) for item in node]
    return node


def lookup(node: object, path: str, default: Any = None) -> Any:
    """``lookup(doc, "spec.config.topics")`` - ``default`` when any step is missing."""
    current = node
    for step in path.split("."):
        if not isinstance(current, Mapping) or step not in current:
            return default
        current = current[step]
    return current


def text(node: object) -> str:
    """Scalar as text (``""`` for mappings, lists and ``None``)."""
    if isinstance(node, bool):
        return str(node).lower()
    return str(node).strip() if isinstance(node, str | int | float) else ""


def split_list(value: object) -> list[str]:
    """``"a, b"`` / ``["a", "b"]`` -> ``["a", "b"]``."""
    items: Iterable[object] = value if isinstance(value, list | tuple) else text(value).split(",")
    return [item for item in (text(i) for i in items) if item]


def mappings(node: object) -> Iterator[Mapping[str, Any]]:
    """The mappings of a list (or the mapping itself)."""
    if isinstance(node, Mapping):
        yield node
    elif isinstance(node, list):
        yield from (item for item in node if isinstance(item, Mapping))
