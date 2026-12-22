"""Parsing Python that is newer than the Python the scanner runs on."""

from __future__ import annotations

import ast
import re
from typing import Final

_BARE_EXCEPT: Final = re.compile(r"^([ \t]*except\*?)[ \t]+([\w.]+(?:[ \t]*,[ \t]*[\w.]+)+)[ \t]*(?=:)", re.MULTILINE)
"""``except ValueError, TypeError:`` - without parentheses since Python 3.14 (PEP 758)."""


def parse_python(source: str, filename: str = "<unknown>") -> ast.Module:
    """The tree of ``source``, in the syntax of any Python this interpreter reads and of PEP 758."""
    try:
        return ast.parse(source, filename=filename)
    except SyntaxError as error:
        older = _BARE_EXCEPT.sub(r"\1 (\2)", source)
        if older == source:
            raise
        try:
            return ast.parse(older, filename=filename)
        except SyntaxError:
            raise error from None
