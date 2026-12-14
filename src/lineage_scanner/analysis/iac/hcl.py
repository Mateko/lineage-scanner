"""HCL native syntax (Terraform, Terragrunt, Packer, Nomad): a tolerant parser.

The parser follows the HCL native syntax specification (``hashicorp/hcl``, ``hclsyntax/spec.md``) and builds a
small syntax tree - a :class:`Body` of attributes and blocks whose values are expression nodes. It evaluates
nothing; :mod:`lineage_scanner.analysis.iac.terraform` does. Tolerance over strictness: an expression that
cannot be parsed becomes :class:`Raw`, a malformed line is skipped up to its end, and :func:`parse` never
raises, so one odd construct costs one attribute rather than the file.
"""

from __future__ import annotations

import bisect
import functools
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from typing import Final, NamedTuple

# ------------------------------------------------------------------ syntax tree


@dataclass(frozen=True, slots=True)
class Literal:
    value: str | int | float | bool | None


@dataclass(frozen=True, slots=True)
class TemplateIf:
    condition: Expr
    then: tuple[TemplatePart, ...]
    otherwise: tuple[TemplatePart, ...] = ()


@dataclass(frozen=True, slots=True)
class TemplateFor:
    key: str | None
    value: str
    collection: Expr
    body: tuple[TemplatePart, ...]


type TemplatePart = str | Expr | TemplateIf | TemplateFor


@dataclass(frozen=True, slots=True)
class Template:
    """A quoted string or heredoc with interpolations / directives; ``line`` is where its text starts."""

    parts: tuple[TemplatePart, ...]
    line: int = 0


@dataclass(frozen=True, slots=True)
class TupleExpr:
    items: tuple[Expr, ...]


@dataclass(frozen=True, slots=True)
class ObjectExpr:
    items: tuple[tuple[Expr, Expr], ...]


@dataclass(frozen=True, slots=True)
class Variable:
    name: str


@dataclass(frozen=True, slots=True)
class GetAttr:
    target: Expr
    name: str


@dataclass(frozen=True, slots=True)
class Index:
    target: Expr
    key: Expr


@dataclass(frozen=True, slots=True)
class Splat:
    """``target[*].each`` - ``each`` is evaluated with :data:`SPLAT_ITEM` bound to every element."""

    target: Expr
    each: Expr


@dataclass(frozen=True, slots=True)
class Call:
    name: str
    args: tuple[Expr, ...]
    expand: bool = False


@dataclass(frozen=True, slots=True)
class ForExpr:
    key: str | None
    value: str
    collection: Expr
    result: Expr
    result_key: Expr | None = None  # object form: ``{for k, v in m : <result_key> => <result>}``
    condition: Expr | None = None
    group: bool = False


@dataclass(frozen=True, slots=True)
class Conditional:
    condition: Expr
    then: Expr
    otherwise: Expr


@dataclass(frozen=True, slots=True)
class Binary:
    operator: str
    left: Expr
    right: Expr


@dataclass(frozen=True, slots=True)
class Unary:
    operator: str
    operand: Expr


@dataclass(frozen=True, slots=True)
class Raw:
    """An expression the parser could not read (its source text)."""

    text: str


type Expr = (
    Literal | Template | TupleExpr | ObjectExpr | Variable | GetAttr | Index | Splat | Call | ForExpr | Conditional
    | Binary | Unary | Raw
)  # fmt: skip

SPLAT_ITEM: Final = "*"


@dataclass(frozen=True, slots=True)
class Attribute:
    name: str
    expr: Expr
    line: int


@dataclass(frozen=True, slots=True)
class Block:
    type: str
    labels: tuple[str, ...]
    body: Body
    line: int


@dataclass(frozen=True, slots=True)
class Body:
    attributes: Mapping[str, Attribute] = field(default_factory=dict)
    blocks: tuple[Block, ...] = ()

    def blocks_of(self, *types: str) -> Iterator[Block]:
        return (block for block in self.blocks if block.type in types)


# ------------------------------------------------------------------ lexer

_TOKEN: Final = re.compile(
    r"""
      (?P<space>[ \t\r\f﻿~]+)
    | (?P<comment>\#[^\n]*|//[^\n]*)
    | (?P<block>/\*.*?(?:\*/|\Z))
    | (?P<newline>\n)
    | (?P<heredoc><<(?P<indent>-?)(?P<marker>[A-Za-z_][\w\-]*)[ \t]*\r?\n)
    | (?P<number>\d+(?:\.\d+)?(?:[eE][+\-]?\d+)?)
    | (?P<ident>[A-Za-z_][\w\-]*(?:::[A-Za-z_][\w\-]*)*)
    | (?P<quote>")
    | (?P<punct>\.\.\.|=>|==|!=|<=|>=|&&|\|\||[\-+*/%<>!=?:.,()\[\]{}])
    """,
    re.VERBOSE | re.DOTALL,
)
_ESCAPES: Final = {"n": "\n", "r": "\r", "t": "\t", '"': '"', "\\": "\\"}

NEWLINE: Final = "newline"
IDENT: Final = "ident"
NUMBER: Final = "number"
PUNCT: Final = "punct"
TEMPLATE: Final = "template"
EOF: Final = "eof"


class _Interpolation(NamedTuple):
    tokens: list[Token]
    directive: bool


type _RawPart = str | _Interpolation


class Token(NamedTuple):
    kind: str
    value: object
    line: int
    start: int
    end: int


class _Lexer:
    def __init__(self, source: str) -> None:
        self.source = source
        self._lines = [i for i, char in enumerate(source) if char == "\n"]

    def line(self, position: int) -> int:
        return bisect.bisect_left(self._lines, position) + 1

    def tokens(self, position: int = 0, *, interpolation: bool = False) -> tuple[list[Token], int]:
        """Tokens from ``position``; inside an interpolation, up to its closing ``}`` (returns the end after it)."""
        source, tokens, depth = self.source, [], 0
        while position < len(source):
            match = _TOKEN.match(source, position)
            if match is None:
                position += 1  # a character HCL does not know: skip it
                continue
            kind, start, end = match.lastgroup, match.start(), match.end()
            if kind in {"space", "comment", "block"}:
                position = end
                continue
            if kind == "heredoc":
                token, position = self._heredoc(match)
                tokens.append(token)
                continue
            if kind == "quote":
                parts, position = self.template_parts(end, quoted=True)
                tokens.append(Token(TEMPLATE, parts, self.line(start), start, position))
                continue
            text = match.group()
            if kind == "punct" and interpolation:
                if text == "{":
                    depth += 1
                elif text == "}":
                    if depth == 0:
                        return tokens, end
                    depth -= 1
            value: object = text
            if kind == "number":
                value = float(text) if any(c in text for c in ".eE") else int(text)
            tokens.append(Token(kind or "", value, 0, start, end))  # lines are looked up only where needed
            position = end
        return tokens, position

    def _heredoc(self, match: re.Match[str]) -> tuple[Token, int]:
        marker, strip = match.group("marker"), bool(match.group("indent"))
        content_start = match.end()
        closing = re.compile(rf"^[ \t]*{re.escape(marker)}[ \t]*\r?$", re.MULTILINE)
        found = closing.search(self.source, content_start)
        content_end = found.start() if found else len(self.source)
        resume = found.end() if found else len(self.source)
        lines = self.source[content_start:content_end].split("\n")
        if strip:
            widths = [len(line) - len(line.lstrip(" \t")) for line in lines if line.strip()]
            cut = min(widths, default=0)
            lines = [line[cut:] for line in lines]
        text = "\n".join(lines)
        parts = _Lexer(text).template_parts(0, quoted=False)[0] if ("${" in text or "%{" in text) else [text]
        return Token(TEMPLATE, parts, self.line(content_start), match.start(), resume), resume

    def template_parts(self, position: int, *, quoted: bool) -> tuple[list[_RawPart], int]:
        source, buffer = self.source, []
        parts: list[_RawPart] = []
        strip_next = False
        while position < len(source):
            char = source[position]
            if quoted and char == '"':
                position += 1
                break
            if quoted and char == "\n":  # unterminated string: stop at the line end
                break
            if quoted and char == "\\" and position + 1 < len(source):
                escape = source[position + 1]
                if escape in "uU":
                    width = 4 if escape == "u" else 8
                    digits = source[position + 2 : position + 2 + width]
                    try:
                        buffer.append(chr(int(digits, 16)))
                        position += 2 + width
                        continue
                    except ValueError:
                        pass
                buffer.append(_ESCAPES.get(escape, escape))
                position += 2
                continue
            if source.startswith(("$${", "%%{"), position):  # escapes for a literal `${` / `%{`
                buffer.append(source[position + 1 : position + 3])
                position += 3
                continue
            if char in "$%" and source.startswith("{", position + 1):
                start = position + 2
                if source.startswith("~", start):
                    start += 1
                    while buffer and buffer[-1] in " \t\r\n":
                        buffer.pop()
                text = "".join(buffer)
                if strip_next:
                    text = text.lstrip(" \t\r\n")
                if text:
                    parts.append(text)
                buffer = []
                tokens, position = self.tokens(start, interpolation=True)
                strip_next = source[position - 2 : position - 1] == "~"
                parts.append(_Interpolation(tokens, directive=char == "%"))
                continue
            buffer.append(char)
            position += 1
        text = "".join(buffer)
        if strip_next:
            text = text.lstrip(" \t\r\n")
        if text:
            parts.append(text)
        return parts, position


# ------------------------------------------------------------------ parser

_PRECEDENCE: Final = {
    "||": 1, "&&": 2, "==": 3, "!=": 3, ">": 4, ">=": 4, "<": 4, "<=": 4, "+": 5, "-": 5, "*": 6, "/": 6, "%": 6,
}  # fmt: skip
_KEYWORDS: Final = {"true": True, "false": False, "null": None}
_CLOSERS: Final = {")": "(", "]": "[", "}": "{"}
_EOF: Final = Token(EOF, None, 0, 0, 0)


class _ParseError(Exception):
    pass


class _Parser:
    def __init__(self, tokens: list[Token], lexer: _Lexer) -> None:
        self._tokens = tokens
        self._lexer = lexer
        self._index = 0
        self._newlines_ignored = 0

    # ----------------------------------------------------------- tokens
    def _peek(self, offset: int = 0) -> Token:
        index = self._index
        if self._newlines_ignored:
            while index < len(self._tokens) and self._tokens[index].kind == NEWLINE:
                index += 1
            self._index = index
        for _ in range(offset):
            index += 1
            while self._newlines_ignored and index < len(self._tokens) and self._tokens[index].kind == NEWLINE:
                index += 1
        return self._tokens[index] if index < len(self._tokens) else _EOF

    def _next(self) -> Token:
        token = self._peek()
        self._index += 1
        return token

    def _is(self, value: str, offset: int = 0) -> bool:
        token = self._peek(offset)
        return token.kind == PUNCT and token.value == value

    def _accept(self, value: str) -> bool:
        if self._is(value):
            self._index += 1
            return True
        return False

    def _expect(self, value: str) -> None:
        if not self._accept(value):
            raise _ParseError(f"expected {value!r}, found {self._peek().value!r}")

    # ------------------------------------------------------------- body
    def body(self, *, nested: bool) -> Body:
        attributes: dict[str, Attribute] = {}
        blocks: list[Block] = []
        while True:
            token = self._peek()
            if token.kind == EOF:
                break
            if token.kind == NEWLINE:
                self._index += 1
                continue
            if token.kind == PUNCT and token.value == "}":
                self._index += 1
                if nested:
                    break
                continue
            if token.kind != IDENT:
                self._skip_line()
                continue
            self._index += 1
            name = str(token.value)
            if self._accept("="):
                start = self._index
                try:
                    expr = self.expression()
                except _ParseError:
                    self._index = start
                    expr = Raw(self._skip_line())
                attributes.setdefault(name, Attribute(name, expr, self._line(token)))
                if self._peek().kind not in {NEWLINE, EOF} and not self._is("}"):
                    self._skip_line()
                continue
            labels: list[str] = []
            while self._peek().kind in {IDENT, TEMPLATE}:
                label = self._next()
                labels.append(str(label.value) if label.kind == IDENT else _literal_text(label))
            if self._accept("{"):
                blocks.append(Block(name, tuple(labels), self.body(nested=True), self._line(token)))
            else:
                self._skip_line()
        return Body(attributes, tuple(blocks))

    def _line(self, token: Token) -> int:
        return token.line or self._lexer.line(token.start)

    def _skip_line(self) -> str:
        """Skip to the end of the line - bracket-aware, never past the ``}`` closing the current block.

        A closing bracket that does not match the innermost open one ends the skip: in ``c = [1,`` followed by
        ``}``, the brace closes the block, not the tuple.
        """
        opened: list[str] = []
        start = self._index
        while self._index < len(self._tokens):
            token = self._tokens[self._index]
            if token.kind == NEWLINE and not opened:
                break
            if token.kind == PUNCT:
                if token.value in _CLOSERS.values():
                    opened.append(str(token.value))
                elif token.value in _CLOSERS:
                    if not opened or opened[-1] != _CLOSERS[str(token.value)]:
                        break
                    opened.pop()
            self._index += 1
        tokens = self._tokens[start : self._index]
        return self._lexer.source[tokens[0].start : tokens[-1].end] if tokens else ""

    # ------------------------------------------------------ expressions
    def expression(self) -> Expr:
        condition = self._binary(1)
        if self._accept("?"):
            then = self.expression()
            self._expect(":")
            return Conditional(condition, then, self.expression())
        return condition

    def _binary(self, minimum: int) -> Expr:
        """Precedence climbing: operators of at least ``minimum`` precedence, left-associative."""
        left = self._unary()
        while True:
            token = self._peek()
            precedence = _PRECEDENCE.get(str(token.value)) if token.kind == PUNCT else None
            if precedence is None or precedence < minimum:
                return left
            self._index += 1
            left = Binary(str(token.value), left, self._binary(precedence + 1))

    def _unary(self) -> Expr:
        if self._is("-") or self._is("!"):
            operator = str(self._next().value)
            return Unary(operator, self._unary())
        return self._postfix(self._term())

    def _term(self) -> Expr:
        token = self._next()
        if token.kind == NUMBER:
            return Literal(token.value)  # type: ignore[arg-type]
        if token.kind == TEMPLATE:
            return self._template(token)
        if token.kind == IDENT:
            name = str(token.value)
            if name in _KEYWORDS:
                return Literal(_KEYWORDS[name])
            if self._is("("):
                return self._call(name)
            return Variable(name)
        if token.kind == PUNCT:
            if token.value == "(":
                with self._ignoring_newlines():
                    expr = self.expression()
                    self._expect(")")
                return expr
            if token.value == "[":
                return self._tuple()
            if token.value == "{":
                return self._object()
        raise _ParseError(f"unexpected {token.value!r}")

    def _postfix(self, expr: Expr) -> Expr:
        while True:
            if self._is("."):
                following = self._peek(1)
                if following.kind == IDENT:
                    self._index += 1
                    expr = GetAttr(expr, str(self._next().value))
                elif following.kind == NUMBER and isinstance(following.value, int):
                    self._index += 1
                    expr = Index(expr, Literal(following.value))
                    self._index += 1
                elif following.kind == PUNCT and following.value == "*":
                    self._index += 2
                    expr = Splat(expr, self._splat_steps(attributes_only=True))
                else:
                    return expr
            elif self._is("["):
                if self._is("*", 1) and self._is("]", 2):
                    for _ in range(3):
                        self._next()
                    expr = Splat(expr, self._splat_steps(attributes_only=False))
                    continue
                self._index += 1
                with self._ignoring_newlines():
                    key = self.expression()
                    self._expect("]")
                expr = Index(expr, key)
            else:
                return expr

    def _splat_steps(self, *, attributes_only: bool) -> Expr:
        each: Expr = Variable(SPLAT_ITEM)
        while True:
            if self._is(".") and self._peek(1).kind == IDENT:
                self._index += 1
                each = GetAttr(each, str(self._next().value))
            elif not attributes_only and self._is("["):
                self._index += 1
                with self._ignoring_newlines():
                    key = self.expression()
                    self._expect("]")
                each = Index(each, key)
            else:
                return each

    def _call(self, name: str) -> Expr:
        self._expect("(")
        args: list[Expr] = []
        expand = False
        with self._ignoring_newlines():
            while not self._accept(")"):
                if self._peek().kind == EOF:
                    raise _ParseError("unterminated call")
                args.append(self.expression())
                if self._accept("..."):
                    expand = True
                if not self._accept(",") and not self._is(")"):
                    raise _ParseError("expected ',' or ')'")
        return Call(name, tuple(args), expand)

    def _tuple(self) -> Expr:
        with self._ignoring_newlines():
            if self._peek().kind == IDENT and self._peek().value == "for":
                expr = self._for(closing="]")
                self._expect("]")
                return expr
            items: list[Expr] = []
            while not self._accept("]"):
                if self._peek().kind == EOF:
                    raise _ParseError("unterminated tuple")
                items.append(self.expression())
                self._accept(",")
            return TupleExpr(tuple(items))

    def _object(self) -> Expr:
        with self._ignoring_newlines():
            if self._peek().kind == IDENT and self._peek().value == "for" and not self._is("=", 1):
                expr = self._for(closing="}")
                self._expect("}")
                return expr
            items: list[tuple[Expr, Expr]] = []
            while not self._accept("}"):
                if self._peek().kind == EOF:
                    raise _ParseError("unterminated object")
                key: Expr
                if self._peek().kind == IDENT and (self._is("=", 1) or self._is(":", 1)):
                    key = Literal(str(self._next().value))
                else:
                    key = self.expression()
                if not (self._accept("=") or self._accept(":")):
                    raise _ParseError("expected '=' or ':'")
                items.append((key, self.expression()))
                self._accept(",")
            return ObjectExpr(tuple(items))

    def _for(self, *, closing: str) -> Expr:
        self._next()  # `for`
        first = self._identifier()
        second = self._identifier() if self._accept(",") else None
        key, value = (first, second) if second is not None else (None, first)
        if self._identifier() != "in":
            raise _ParseError("expected 'in'")
        collection = self.expression()
        self._expect(":")
        result = self.expression()
        result_key: Expr | None = None
        group = False
        if closing == "}":
            self._expect("=>")
            result_key, result = result, self.expression()
            group = self._accept("...")
        condition: Expr | None = None
        if self._peek().kind == IDENT and self._peek().value == "if":
            self._index += 1
            condition = self.expression()
        return ForExpr(key, value, collection, result, result_key, condition, group)

    def _identifier(self) -> str:
        token = self._next()
        if token.kind != IDENT:
            raise _ParseError("expected an identifier")
        return str(token.value)

    # --------------------------------------------------------- templates
    def _template(self, token: Token) -> Expr:
        raw: list[_RawPart] = token.value  # type: ignore[assignment]
        heredoc = self._lexer.source.startswith("<<", token.start)
        if all(isinstance(part, str) for part in raw):
            text = "".join(raw)  # type: ignore[arg-type]
            return Template((text,), token.line) if heredoc else Literal(text)
        parts, _ = self._template_parts(raw, 0, ())
        if len(parts) == 1 and not isinstance(parts[0], str | TemplateIf | TemplateFor):
            return parts[0]  # "${expr}" is the value of expr, not its string form
        return Template(tuple(parts), token.line)

    def _template_parts(self, raw: list[_RawPart], index: int, stop: tuple[str, ...]) -> tuple[list[TemplatePart], int]:
        parts: list[TemplatePart] = []
        while index < len(raw):
            part = raw[index]
            if isinstance(part, str):
                parts.append(part)
                index += 1
                continue
            parser = _Parser(part.tokens, self._lexer)
            parser._newlines_ignored = 1
            if not part.directive:
                try:
                    parts.append(parser.expression())
                except _ParseError:
                    parts.append(Raw(""))
                index += 1
                continue
            keyword = parser._peek().value
            if keyword in stop:
                return parts, index
            index += 1
            try:
                if keyword == "if":
                    parser._index += 1
                    condition = parser.expression()
                    then, index = self._template_parts(raw, index, ("else", "endif"))
                    otherwise: list[TemplatePart] = []
                    if index < len(raw) and _directive_keyword(raw[index]) == "else":
                        otherwise, index = self._template_parts(raw, index + 1, ("endif",))
                    parts.append(TemplateIf(condition, tuple(then), tuple(otherwise)))
                    index += 1  # endif
                elif keyword == "for":
                    parser._index += 1
                    first = parser._identifier()
                    second = parser._identifier() if parser._accept(",") else None
                    if parser._identifier() != "in":
                        raise _ParseError("expected 'in'")
                    collection = parser.expression()
                    body, index = self._template_parts(raw, index, ("endfor",))
                    key, value = (first, second) if second is not None else (None, first)
                    parts.append(TemplateFor(key, value, collection, tuple(body)))
                    index += 1  # endfor
            except _ParseError:
                parts.append(Raw(""))
        return parts, index

    # ------------------------------------------------------------ helpers
    def _ignoring_newlines(self) -> _NewlineScope:
        return _NewlineScope(self)


class _NewlineScope:
    """Newlines are insignificant inside parentheses, brackets and braces of expressions."""

    __slots__ = ("_parser",)

    def __init__(self, parser: _Parser) -> None:
        self._parser = parser

    def __enter__(self) -> None:
        self._parser._newlines_ignored += 1

    def __exit__(self, *_: object) -> None:
        self._parser._newlines_ignored -= 1


def _directive_keyword(part: _RawPart) -> object:
    if isinstance(part, _Interpolation) and part.directive and part.tokens:
        return part.tokens[0].value
    return None


def _literal_text(token: Token) -> str:
    return "".join(part for part in token.value if isinstance(part, str))  # type: ignore[attr-defined]


# ------------------------------------------------------------------ API


@functools.lru_cache(maxsize=128)
def parse(source: str) -> Body:
    """The body of an HCL file; never raises. Bodies are shared between callers: treat them as immutable."""
    lexer = _Lexer(source)
    tokens, _ = lexer.tokens()
    try:
        return _Parser(tokens, lexer).body(nested=False)
    except (_ParseError, RecursionError):
        return Body()


def parse_template(source: str) -> Expr:
    """A string as an HCL template (``templatefile``): literal text with ``${...}`` / ``%{...}``."""
    if "${" not in source and "%{" not in source:
        return Literal(source)
    lexer = _Lexer(source)
    raw, _ = lexer.template_parts(0, quoted=False)
    try:
        return _Parser([], lexer)._template(Token(TEMPLATE, raw, 1, 0, len(source)))
    except (_ParseError, RecursionError):
        return Literal(source)
