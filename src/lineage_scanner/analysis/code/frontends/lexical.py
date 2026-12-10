"""Universal, dependency-free frontend based on a regex lexer.

It understands just enough syntax to be useful for *any* curly-brace or
scripting language:

* comments and string literals (per-language :class:`SyntaxProfile`),
* call sites ``callee(arg, kw=arg, {key: "value"})`` including fluent chains
  ``spark.read.format("csv").load("x")`` and generic calls ``Query<T>(...)``,
* string concatenation and constant propagation
  (``String sql = "SELECT ..." + "FROM t"; stmt.executeQuery(sql)``),
* transparent "wrapper" calls (``Paths.get("a", "b")``, ``URI.create(...)``),
* assignments of call results, which enables taint-based flow inference,
  also inside lambdas / callbacks (``app.get("/", () => { const q = ... })``).
"""

from __future__ import annotations

import itertools
import re
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Final

from lineage_scanner.analysis.code.frontends.syntax import (
    NON_CALL_KEYWORDS,
    SyntaxProfile,
    literal_body,
    normalize_callee,
    profile_for,
)
from lineage_scanner.analysis.code.model import (
    MODULE_SCOPE,
    Argument,
    Assignment,
    CallSite,
    CodeModel,
    StringLiteral,
)
from lineage_scanner.discovery.languages import Language

#: Calls whose result is a path / URI joined from their string arguments.
JOIN_WRAPPERS: Final = frozenset(
    {
        "paths.get", "path.of", "file", "io.file", "path.join", "path.resolve", "filepath.join",
        "path.combine", "os.path.join", "file.path", "here", "pathbuf.from", "path.new",
        "fs.path", "uri.create", "uri", "url", "uri.parse", "url.parse", "net.uri", "net.url",
        "uri.new", "urljoin", "path", "file.new",
    }
)  # fmt: skip
#: Calls whose result is (a template built from) their first argument.
PASSTHROUGH_WRAPPERS: Final = frozenset(
    {
        "text", "sql", "sql.raw", "string.format", "fmt.sprintf", "format", "sprintf", "string",
        "str", "strings.trimspace", "dedent", "trimindent", "trimmargin", "stripmargin", "raw",
        "prisma.sql", "knex.raw", "sqlalchemy.text", "glue", "paste0", "paste", "trim",
        "aws.string", "string.valueof", "strings.join", "path.normalize",
    }
)  # fmt: skip
#: Calls building a collection from their arguments (``Arrays.asList("a", "b")``).
LIST_WRAPPERS: Final = frozenset(
    {
        "arrays.aslist", "list.of", "set.of", "collections.singletonlist", "collections.singleton",
        "listof", "setof", "arrayof", "mutablelistof", "seq", "list", "vec", "array", "c",
        "immutablelist.of", "lists.newarraylist", "stream.of", "array.of", "new.list", "new.array",
    }
)  # fmt: skip
_BRACE_LITERAL_LANGUAGES: Final = frozenset({"go", "rust"})
_BRACE_LITERAL_CONTEXT: Final = frozenset({"&", "(", ",", "=", ":=", "return", "{", ":", "[", "<-"})
_PATH_METHODS: Final = frozenset(
    {"tofile", "topath", "touri", "tourl", "tostring", "normalize", "toabsolutepath", "getpath",
     "getabsolutepath", "to_string", "to_path_buf", "as_path"}
)  # fmt: skip
_CONTINUATION: Final = frozenset({"+", ".", ",", "=", "(", "[", "{", ":=", "<-", "&&", "||", "?", ":"})
_CONNECTORS: Final = frozenset({".", "?", "::", "->", "?."})
_BOUNDARIES: Final = frozenset({";", "{", "}", "(", ")", ","})


@dataclass(frozen=True, slots=True)
class Token:
    kind: str
    text: str
    line: int
    column: int


@lru_cache(maxsize=64)
def _master_pattern(profile: SyntaxProfile) -> re.Pattern[str]:
    parts = [f"(?P<comment>{profile.comments})", f"(?P<string>{'|'.join(profile.strings)})"]
    if profile.discard:
        parts.append(f"(?P<discard>{'|'.join(profile.discard)})")
    parts += [
        r"(?P<newline>\n)",
        r"(?P<space>[ \t\r\f]+)",
        r"(?P<ident>[A-Za-z_$@][\w$]*(?:\s*(?:\?\.|!!\.|::|->|\\|\.)\s*[A-Za-z_$][\w$]*)*!?)",
        r"(?P<number>\d[\w.]*)",
        r"(?P<op><<-|<-|:=|===|==|=>|!=|<=|>=|\+=|&&|\|\||::|->|\?\.)",
        r"(?P<punct>[(){}\[\],=:;+.<>?])",
        r"(?P<other>.)",
    ]
    return re.compile("|".join(parts), re.MULTILINE)


def tokenize(source: str, profile: SyntaxProfile) -> list[Token]:
    """Split ``source`` into significant tokens (comments/whitespace dropped)."""
    tokens: list[Token] = []
    line = 1
    line_start = 0
    for match in _master_pattern(profile).finditer(source):
        kind = match.lastgroup or "other"
        if kind.startswith("lua_"):
            kind = "string" if match.group("string") else "comment"
        text = match.group(0)
        if kind not in {"space", "comment", "discard"}:
            tokens.append(Token(kind, text, line, match.start() - line_start))
        newlines = text.count("\n")
        if newlines:
            line += newlines
            line_start = match.start() + text.rfind("\n") + 1
    return tokens


@dataclass(slots=True)
class _ValueBuilder:
    """Accumulates one argument (or the right-hand side of an assignment)."""

    position: int | None
    line: int
    keyword: str | None = None
    parts: list[str] = field(default_factory=list)
    values: list[str] = field(default_factory=list)
    literals: list[str] = field(default_factory=list)
    names: set[str] = field(default_factory=set)
    inputs: set[int] = field(default_factory=set)
    expression: list[str] = field(default_factory=list)
    static: bool = True
    has_text: bool = False
    extra: list[Argument] = field(default_factory=list)

    def add_text(self, text: str, *, static: bool = True, literal: str | None = None) -> None:
        self.parts.append(text)
        self.has_text = True
        self.static = self.static and static
        if literal is not None:
            self.literals.append(literal)
        self.expression.append(repr(text) if literal is not None else text)

    def add_placeholder(self, text: str) -> None:
        self.parts.append("{" + text + "}")
        self.static = False
        self.expression.append(text)

    @property
    def is_empty(self) -> bool:
        return not (self.parts or self.values or self.names or self.inputs)

    def build(self) -> Argument | None:
        if self.is_empty:
            return None
        return Argument(
            value="".join(self.parts) if self.has_text else None,
            position=self.position,
            keyword=self.keyword,
            values=tuple(self.values),
            static=self.static and self.has_text,
            names=frozenset(self.names),
            inputs=frozenset(self.inputs),
            expression=" + ".join(self.expression)[:80],
            line=self.line,
            literals=tuple(self.literals),
        )


@dataclass(slots=True, eq=False)
class _Frame:
    """An open call ``callee(`` whose arguments are being collected."""

    callee: str
    line: int
    column: int
    current: _ValueBuilder
    names: set[str] = field(default_factory=set)
    inputs: set[int] = field(default_factory=set)
    receiver_arguments: tuple[Argument, ...] = ()
    arguments: list[Argument] = field(default_factory=list)
    depth: int = 0
    pending_keyword: str | None = None
    closer: str = ")"

    def next_argument(self, line: int) -> None:
        self._flush()
        self.current = _ValueBuilder(position=(self.current.position or 0) + 1, line=line)

    def finish(self) -> tuple[Argument, ...]:
        self._flush()
        return tuple(self.arguments)

    def _flush(self) -> None:
        self.arguments.extend(self.current.extra)
        built = self.current.build()
        if built is not None:
            self.arguments.append(built)


@dataclass(frozen=True, slots=True)
class _Group:
    """A non-call parenthesis; bumps the nesting depth of its owner frame."""

    owner: _Frame | None


@dataclass(slots=True)
class _PendingAssignment:
    target: str
    rhs: _ValueBuilder
    owner: _Frame | None
    owner_depth: int
    nesting: int = 0


@dataclass(frozen=True, slots=True)
class _Closed:
    call: CallSite
    index: int
    sink: _ValueBuilder | None
    parts_before: int


class LexicalFrontend:
    """:class:`~lineage_scanner.analysis.code.model.Frontend` working for any language."""

    name = "lexical"

    def __init__(self, language: Language | str) -> None:
        self._language = str(language)
        self._profile = profile_for(language)

    def parse(self, source: str, path: str) -> CodeModel:
        return _Parser(tokenize(source, self._profile), self._language, self._profile, source).run()


class _Parser:
    def __init__(self, tokens: list[Token], language: str, profile: SyntaxProfile, source: str) -> None:
        self._tokens = tokens
        self._profile = profile
        self._language = language
        self._lines = source.splitlines()
        self._model = CodeModel(language=language)
        self._seq = itertools.count(1)
        self._stack: list[_Frame | _Group] = []
        self._constants: dict[str, str] = {}
        self._assignment: _PendingAssignment | None = None
        self._last_closed: _Closed | None = None
        self._interpolations = [(re.compile(p), r) for p, r in profile.interpolations]

    def run(self) -> CodeModel:
        for index, token in enumerate(self._tokens):
            handler = getattr(self, f"_on_{token.kind}", None)
            if handler is not None:
                handler(index, token)
        while self._stack:
            self._close(len(self._tokens) - 1)
        self._finish_assignment()
        return self._model

    # ------------------------------------------------------------ state
    def _significant(self, index: int, step: int) -> Token | None:
        cursor = index + step
        while 0 <= cursor < len(self._tokens):
            token = self._tokens[cursor]
            if token.kind != "newline":
                return token
            cursor += step
        return None

    @property
    def _frame(self) -> _Frame | None:
        for entry in reversed(self._stack):
            if isinstance(entry, _Frame):
                return entry
        return None

    def _assignment_active(self) -> bool:
        pending = self._assignment
        return pending is not None and pending.owner is self._frame

    def _sink(self) -> _ValueBuilder | None:
        if self._assignment_active():
            assert self._assignment is not None
            return self._assignment.rhs
        frame = self._frame
        return frame.current if frame is not None else None

    def _string_value(self, raw: str) -> str:
        body = literal_body(raw)
        for pattern, replacement in self._interpolations:
            body = pattern.sub(replacement, body)
        return body

    # --------------------------------------------------------- handlers
    def _on_string(self, index: int, token: Token) -> None:
        value = self._string_value(token.text)
        if value.strip():
            self._model.literals.append(StringLiteral(value, token.line, MODULE_SCOPE))
        previous = self._significant(index, -1)
        if (
            token.text.startswith("`")
            and previous is not None
            and previous.kind == "ident"
            and previous.line == token.line
            and previous.text not in NON_CALL_KEYWORDS
        ):
            self._tagged_template(previous, token, value)
            return
        frame = self._frame
        if frame is not None and frame.depth > 0 and not self._assignment_active():
            self._nested_string(frame, token, value)
            return
        sink = self._sink()
        if sink is None:
            return
        if frame is not None and frame.pending_keyword and sink is frame.current and sink.is_empty:
            sink.keyword = frame.pending_keyword
            frame.pending_keyword = None
        sink.add_text(value, literal=value)

    def _nested_string(self, frame: _Frame, token: Token, value: str) -> None:
        """Strings inside ``{...}`` / ``[...]`` of a call: keyworded or list items."""
        if frame.pending_keyword:
            frame.current.extra.append(
                Argument(
                    value=value,
                    position=frame.current.position,
                    keyword=frame.pending_keyword,
                    line=token.line,
                    literals=(value,),
                    expression=repr(value)[:80],
                )
            )
            frame.pending_keyword = None
        else:
            frame.current.values.append(value)
            frame.current.literals.append(value)

    def _on_ident(self, index: int, token: Token) -> None:
        following = self._significant(index, 1)
        if following is not None and following.kind == "punct" and following.text in {"(", "{"}:
            return
        if _is_string_prefix(token, following):
            return
        frame = self._frame
        if frame is not None and following is not None and following.kind == "punct" and following.text in {"=", ":"}:
            frame.pending_keyword = token.text.rsplit(".", 1)[-1].lstrip("$@")
            if following.text == ":" or frame.depth == 0:
                return
        sink = self._sink()
        if sink is None or token.text in NON_CALL_KEYWORDS:
            return
        if following is not None and following.text in self._profile.assignment_ops:
            return
        name = normalize_callee(token.text)
        sink.names.update({name, name.split(".", 1)[0]})
        constant = self._constants.get(name)
        if constant is not None:
            sink.add_text(constant)
        else:
            sink.add_placeholder(name)

    def _on_punct(self, index: int, token: Token) -> None:
        match token.text:
            case "(":
                self._open(index, token)
            case ")":
                self._close(index)
            case "{":
                if not self._open_brace_literal(index, token):
                    self._nest(+1, index)
            case "[":
                self._nest(+1, index)
            case "}":
                frame = self._frame
                if frame is not None and frame.closer == "}" and frame.depth == 0 and self._stack[-1] is frame:
                    self._close(index)
                else:
                    self._nest(-1, index)
            case "]":
                self._nest(-1, index)
            case ",":
                self._on_comma(token)
            case ";":
                if self._assignment_active():
                    self._finish_assignment()
            case "=":
                self._on_assign(index)
            case _:
                return

    def _on_op(self, index: int, token: Token) -> None:
        if token.text in self._profile.assignment_ops:
            self._on_assign(index)

    def _on_comma(self, token: Token) -> None:
        pending = self._assignment
        if self._assignment_active() and pending is not None and pending.nesting == 0:
            self._finish_assignment()
            return
        frame = self._frame
        if frame is not None and frame.depth == 0 and not self._assignment_active():
            frame.next_argument(token.line)

    def _on_newline(self, index: int, token: Token) -> None:
        pending = self._assignment
        if pending is None or not self._assignment_active() or pending.nesting > 0:
            return
        if self._stack and not isinstance(self._stack[-1], _Frame):
            return
        previous = self._significant(index, -1)
        following = self._significant(index, 1)
        if previous is not None and previous.text in _CONTINUATION:
            return
        if following is not None and (following.text in {".", "+", "?", ":", "?."}):
            return
        self._finish_assignment()

    # ------------------------------------------------------------ calls
    def _callee_index(self, index: int) -> int | None:
        cursor = index - 1
        while cursor >= 0 and self._tokens[cursor].kind == "newline":
            cursor -= 1
        if cursor < 0:
            return None
        if self._tokens[cursor].kind == "punct" and self._tokens[cursor].text == ">":
            depth = 0
            while cursor >= 0:
                text = self._tokens[cursor].text
                depth += (text == ">") - (text == "<")
                if depth == 0:
                    break
                cursor -= 1
            cursor -= 1
        if cursor < 0:
            return None
        token = self._tokens[cursor]
        if token.kind != "ident" or token.text in NON_CALL_KEYWORDS:
            return None
        return cursor

    def _open(self, index: int, token: Token) -> None:
        callee_index = self._callee_index(index)
        if callee_index is None:
            owner = self._frame
            if owner is not None:
                owner.depth += 1
            if self._assignment_active() and self._assignment is not None:
                self._assignment.nesting += 1
            self._stack.append(_Group(owner))
            return
        callee_token = self._tokens[callee_index]
        callee = normalize_callee(callee_token.text)
        names: set[str] = {callee.split(".", 1)[0]} if "." in callee else set()
        inputs: set[int] = set()
        receiver_arguments: tuple[Argument, ...] = ()
        chained = self._chain_base(callee_index)
        if chained is not None:
            callee = f"{chained.call.callee}().{callee}"
            receiver_arguments = chained.call.arguments
            names = set(chained.call.names)
            inputs = {chained.call.id, *chained.call.inputs}
            self._detach(chained)
        self._stack.append(
            _Frame(
                callee=callee,
                line=callee_token.line,
                column=callee_token.column,
                current=_ValueBuilder(position=0, line=token.line),
                names=names,
                inputs=inputs,
                receiver_arguments=receiver_arguments,
            )
        )

    def _open_brace_literal(self, index: int, token: Token) -> bool:
        """Go / Rust composite literals ``&s3.GetObjectInput{Bucket: ...}`` behave like calls."""
        if self._language not in _BRACE_LITERAL_LANGUAGES:
            return False
        cursor = index - 1
        if cursor < 0 or self._tokens[cursor].kind != "ident":
            return False
        callee_token = self._tokens[cursor]
        last = callee_token.text.rsplit(".", 1)[-1]
        if not last[:1].isupper() or callee_token.text in NON_CALL_KEYWORDS:
            return False
        before = self._significant(cursor, -1)
        if before is not None and before.text not in _BRACE_LITERAL_CONTEXT:
            return False
        self._stack.append(
            _Frame(
                callee=normalize_callee(callee_token.text),
                line=callee_token.line,
                column=callee_token.column,
                current=_ValueBuilder(position=0, line=token.line),
                closer="}",
            )
        )
        return True

    def _chain_base(self, callee_index: int) -> _Closed | None:
        """``foo(...).bar(`` -> the closed ``foo`` call when ``bar`` is chained on it."""
        closed = self._last_closed
        if closed is None:
            return None
        cursor = callee_index - 1
        seen_connector = False
        while cursor >= 0 and (self._tokens[cursor].kind == "newline" or self._tokens[cursor].text in _CONNECTORS):
            seen_connector = seen_connector or self._tokens[cursor].text in _CONNECTORS
            cursor -= 1
        return closed if seen_connector and cursor == closed.index else None

    def _detach(self, closed: _Closed) -> None:
        """Undo the contribution of a call that turned out to be a chain receiver."""
        sink = closed.sink
        if sink is None:
            return
        del sink.parts[closed.parts_before :]
        del sink.expression[closed.parts_before :]
        sink.inputs.discard(closed.call.id)
        if not sink.parts:
            sink.has_text = False

    def _close(self, index: int) -> None:
        if not self._stack:
            return
        entry = self._stack.pop()
        if isinstance(entry, _Group):
            if entry.owner is not None:
                entry.owner.depth = max(0, entry.owner.depth - 1)
            if self._assignment_active() and self._assignment is not None:
                self._assignment.nesting = max(0, self._assignment.nesting - 1)
            return
        if self._assignment is not None and self._assignment.owner is entry:
            self._finish_assignment()
        arguments = entry.finish()
        names = set(entry.names)
        inputs = set(entry.inputs)
        for argument in arguments:
            names |= argument.names
            inputs |= argument.inputs
        call = CallSite(
            id=next(self._seq),
            callee=entry.callee,
            arguments=arguments,
            line=entry.line,
            column=entry.column,
            receiver_arguments=entry.receiver_arguments,
            names=frozenset(names),
            inputs=frozenset(inputs),
            text=self._line_text(entry.line),
            via_attribute="." in entry.callee,
        )
        self._model.calls.append(call)
        sink = self._sink()
        parts_before = len(sink.parts) if sink is not None else 0
        self._inject(call, sink)
        self._last_closed = _Closed(call, index, sink, parts_before)

    def _inject(self, call: CallSite, sink: _ValueBuilder | None) -> None:
        """Feed the result of a closed call into the enclosing value."""
        if sink is None:
            return
        frame = self._frame
        if frame is not None and frame.pending_keyword and sink is frame.current and sink.is_empty:
            sink.keyword = frame.pending_keyword
            frame.pending_keyword = None
        literals = [literal for argument in call.arguments for literal in argument.literals]
        key = call.callee.lower()
        if key in LIST_WRAPPERS or ".".join(key.split(".")[-2:]) in LIST_WRAPPERS:
            sink.values.extend(v for a in call.arguments for v in a.candidates)
            sink.literals.extend(literals)
            sink.names |= call.names
            return
        value = wrapper_value(call)
        if value is not None:
            text, static = value
            sink.add_text(text, static=static)
            sink.literals.extend(literals)
            sink.names |= call.names
            return
        sink.inputs.add(call.id)
        sink.add_placeholder(call.callee + "()")

    def _tagged_template(self, callee_token: Token, token: Token, value: str) -> None:
        argument = Argument(value=value, position=0, line=token.line, literals=(value,), expression="`...`")
        call = CallSite(
            id=next(self._seq),
            callee=normalize_callee(callee_token.text),
            arguments=(argument,),
            line=callee_token.line,
            column=callee_token.column,
            text=self._line_text(callee_token.line),
            via_attribute="." in callee_token.text,
        )
        self._model.calls.append(call)
        self._inject(call, self._sink())

    def _nest(self, delta: int, index: int) -> None:
        pending = self._assignment
        if pending is not None and self._assignment_active():
            previous = self._significant(index, -1)
            opens_value = delta > 0 and (
                pending.nesting > 0
                or (previous is not None and previous.text in {"=", ":=", "<-", ",", "(", "[", ":"})
                or (previous is not None and previous.kind == "ident")
            )
            if opens_value or (delta < 0 and pending.nesting > 0):
                pending.nesting += delta
                return
            self._finish_assignment()
        frame = self._frame
        if frame is not None:
            frame.depth = max(0, frame.depth + delta)
            if delta < 0:
                frame.pending_keyword = None

    # ------------------------------------------------------ assignments
    def _on_assign(self, index: int) -> None:
        frame = self._frame
        if self._stack and not isinstance(self._stack[-1], _Frame):
            return
        if frame is not None and frame.depth == 0:
            return
        if self._assignment_active():
            self._finish_assignment()
        target = self._assignment_target(index)
        if target is None:
            return
        token = self._tokens[index]
        self._assignment = _PendingAssignment(
            target=target,
            rhs=_ValueBuilder(position=None, line=token.line),
            owner=frame,
            owner_depth=frame.depth if frame is not None else 0,
        )

    def _assignment_target(self, index: int) -> str | None:
        cursor = index - 1
        previous: Token | None = None
        steps = 0
        while cursor >= 0 and steps < 12:
            token = self._tokens[cursor]
            if token.kind == "newline" or token.text in _BOUNDARIES:
                break
            if token.kind == "punct" and token.text == ":":
                annotated = self._significant(cursor, -1)
                if annotated is not None and annotated.kind == "ident":
                    return normalize_callee(annotated.text)
                return None
            if previous is None:
                previous = token
            cursor -= 1
            steps += 1
        if previous is None or previous.kind != "ident":
            return None
        return normalize_callee(previous.text)

    def _finish_assignment(self) -> None:
        pending = self._assignment
        self._assignment = None
        if pending is None:
            return
        built = pending.rhs.build()
        if built is None:
            self._constants.pop(pending.target, None)
            return
        if built.value is not None and not built.inputs:
            self._constants[pending.target] = built.value
        else:
            self._constants.pop(pending.target, None)
        if pending.owner is not None and built.value is not None:
            pending.owner.current.extra.append(
                Argument(
                    value=built.value,
                    position=pending.owner.current.position,
                    keyword=pending.target.rsplit(".", 1)[-1],
                    static=built.static,
                    line=built.line,
                    literals=built.literals,
                    expression=built.expression,
                )
            )
            pending.owner.pending_keyword = None
        self._model.assignments.append(
            Assignment(
                id=next(self._seq),
                targets=(pending.target,),
                scope=MODULE_SCOPE,
                names=built.names,
                inputs=built.inputs,
                value=built.value if built.static else None,
                line=built.line,
            )
        )

    def _line_text(self, line: int) -> str:
        return self._lines[line - 1].strip() if 0 < line <= len(self._lines) else ""


def _is_string_prefix(token: Token, following: Token | None) -> bool:
    """``s"..."`` (Scala), ``f"..."`` / ``r"..."`` (Python), ``@"..."`` are prefixes, not values."""
    return (
        following is not None
        and following.kind == "string"
        and not following.text.startswith("`")
        and following.line == token.line
        and following.column == token.column + len(token.text)
        and len(token.text) <= 4
    )


def wrapper_value(call: CallSite) -> tuple[str, bool] | None:
    """Value of a transparent wrapper call (``Paths.get("a", "b")`` -> ``a/b``)."""
    key = call.callee.lower()
    arguments = call.arguments
    base, _, method = key.rpartition("().")
    if base and method in _PATH_METHODS:
        key, arguments = base, call.receiver_arguments
    short = ".".join(key.split(".")[-2:])
    positional = [a for a in arguments if a.keyword is None and a.value is not None]
    if not positional:
        return None
    if key in JOIN_WRAPPERS or short in JOIN_WRAPPERS:
        pieces = [a.value for a in positional if a.value is not None]
        text = pieces[0].rstrip("/")
        for piece in pieces[1:]:
            text = f"{text}/{piece.strip('/')}" if text else piece
        return text, all(a.static for a in positional)
    if key in PASSTHROUGH_WRAPPERS or short in PASSTHROUGH_WRAPPERS or key.rsplit(".", 1)[-1] == "text":
        first = positional[0]
        return first.value or "", first.static
    return None
