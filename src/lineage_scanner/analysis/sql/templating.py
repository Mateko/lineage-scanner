"""Normalise templated SQL (dbt/Jinja, Python format strings, driver params).

The goal is not to *render* templates faithfully but to turn them into
parseable SQL while preserving lineage-relevant information: ``ref()`` and
``source()`` calls become real table identifiers and other placeholders become
``__tpl_<name>__`` sentinels that :func:`decode_templates` maps back to
``{name}`` in dataset names.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Final

_JINJA_COMMENT: Final = re.compile(r"\{#.*?#\}", re.DOTALL)
_REF: Final = re.compile(
    r"\{\{-?\s*ref\(\s*(?:['\"](?P<pkg>[^'\"]+)['\"]\s*,\s*)?['\"](?P<model>[^'\"]+)['\"]"
    r"\s*(?:,\s*v(?:ersion)?\s*=\s*[^)]*)?\)\s*-?\}\}"
)
_SOURCE: Final = re.compile(
    r"\{\{-?\s*source\(\s*['\"](?P<src>[^'\"]+)['\"]\s*,\s*['\"](?P<tbl>[^'\"]+)['\"]\s*\)\s*-?\}\}"
)
_CONFIG: Final = re.compile(r"\{\{-?\s*config\((?P<args>.*?)\)\s*-?\}\}", re.DOTALL)
_MATERIALIZED: Final = re.compile(r"materialized\s*=\s*['\"](?P<value>\w+)['\"]")
_VAR: Final = re.compile(r"\{\{-?\s*var\(\s*['\"](?P<name>[^'\"]+)['\"][^}]*\}\}")
_THIS: Final = re.compile(r"\{\{-?\s*this\s*-?\}\}")
_EXPRESSION: Final = re.compile(r"\{\{-?(?P<body>.*?)-?\}\}", re.DOTALL)
_STATEMENT: Final = re.compile(r"\{%-?.*?-?%\}", re.DOTALL)
_DOLLAR: Final = re.compile(r"\$\{(?P<name>[\w.\-]+)\}")
_PY_FORMAT: Final = re.compile(r"(?<![{$\\])\{(?P<name>[A-Za-z_][\w.]*|\d*)(?:![rsa])?(?::[^{}]*)?\}(?!\})")
_PCT_NAMED: Final = re.compile(r"%\((?P<name>\w+)\)[sd]")
_PCT_POSITIONAL: Final = re.compile(r"(?<!%)%[sd]")
_NON_WORD: Final = re.compile(r"\W+")


@dataclass(frozen=True, slots=True)
class TemplateInfo:
    """What we learned from the template markup itself."""

    sql: str
    refs: tuple[str, ...] = ()
    sources: tuple[str, ...] = ()
    materialized: str | None = None
    is_dbt: bool = False
    placeholders: tuple[str, ...] = field(default=())


def sentinel(name: str) -> str:
    cleaned = _NON_WORD.sub("_", name.strip()).strip("_") or "param"
    return f"__tpl_{cleaned[:40]}__"


def render_template(sql: str) -> TemplateInfo:
    """Replace template constructs with parseable SQL."""
    refs: list[str] = []
    sources: list[str] = []
    placeholders: list[str] = []
    materialized: str | None = None

    def _ref(match: re.Match[str]) -> str:
        refs.append(match.group("model"))
        return match.group("model")

    def _source(match: re.Match[str]) -> str:
        name = f"{match.group('src')}.{match.group('tbl')}"
        sources.append(name)
        return name

    def _config(match: re.Match[str]) -> str:
        nonlocal materialized
        found = _MATERIALIZED.search(match.group("args"))
        if found:
            materialized = found.group("value")
        return ""

    def _placeholder(name: str) -> str:
        placeholders.append(name)
        return sentinel(name)

    text = _JINJA_COMMENT.sub("", sql)
    text = _CONFIG.sub(_config, text)
    is_dbt = bool(_REF.search(text) or _SOURCE.search(text)) or materialized is not None
    text = _REF.sub(_ref, text)
    text = _SOURCE.sub(_source, text)
    text = _THIS.sub(lambda _: _placeholder("this"), text)
    text = _VAR.sub(lambda m: _placeholder(m.group("name")), text)
    text = _EXPRESSION.sub(lambda m: _placeholder(m.group("body")), text)
    text = _STATEMENT.sub("", text)
    text = _DOLLAR.sub(lambda m: _placeholder(m.group("name")), text)
    text = _PCT_NAMED.sub(lambda m: f":{m.group('name')}", text)
    text = _PCT_POSITIONAL.sub("?", text)
    text = _PY_FORMAT.sub(lambda m: _placeholder(m.group("name") or "param"), text)
    return TemplateInfo(
        sql=text,
        refs=tuple(dict.fromkeys(refs)),
        sources=tuple(dict.fromkeys(sources)),
        materialized=materialized,
        is_dbt=is_dbt,
        placeholders=tuple(dict.fromkeys(placeholders)),
    )
