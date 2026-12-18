"""Optional tree-sitter frontend (``pip install lineage-scanner[treesitter]``).

Rather than hard-coding per-grammar queries, the walker relies on structural
conventions shared by tree-sitter grammars: call nodes expose an
``arguments`` child, assignments expose ``name|left|pattern`` and
``value|right`` fields and string literals have ``string`` in their type.
This keeps support for a new grammar down to one line in
:data:`_GRAMMARS`.
"""

from __future__ import annotations

import importlib
import itertools
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Final

from lineage_scanner.analysis.code.frontends.lexical import LIST_WRAPPERS, wrapper_value
from lineage_scanner.analysis.code.frontends.syntax import literal_body, normalize_callee, profile_for
from lineage_scanner.analysis.code.model import (
    MODULE_SCOPE,
    Argument,
    Assignment,
    CallSite,
    CodeModel,
    FrontendError,
    FunctionDef,
    StringLiteral,
)
from lineage_scanner.discovery.languages import Language

if TYPE_CHECKING:
    from tree_sitter import Node, Parser

_GRAMMARS: Final[dict[Language, tuple[str, str]]] = {
    Language.JAVA: ("tree_sitter_java", "language"),
    Language.JAVASCRIPT: ("tree_sitter_javascript", "language"),
    Language.TYPESCRIPT: ("tree_sitter_typescript", "language_tsx"),
    Language.GO: ("tree_sitter_go", "language"),
    Language.CSHARP: ("tree_sitter_c_sharp", "language"),
    Language.RUST: ("tree_sitter_rust", "language"),
    Language.RUBY: ("tree_sitter_ruby", "language"),
    Language.PHP: ("tree_sitter_php", "language_php"),
    Language.SCALA: ("tree_sitter_scala", "language"),
    Language.KOTLIN: ("tree_sitter_kotlin", "language"),
}
_ARGUMENT_CONTAINERS: Final = frozenset(
    {"arguments", "argument_list", "value_arguments", "annotation_argument_list", "call_suffix"}
)
_ARGUMENT_WRAPPERS: Final = frozenset(
    {"argument", "value_argument", "pair", "keyword_argument", "named_argument",
     "element_value_pair", "assignment_expression", "assignment"}
)  # fmt: skip
_STRING_EXCLUDE: Final = ("content", "fragment", "escape", "start", "end", "interpolation", "quote")
_NAME_FIELDS: Final = ("name", "left", "pattern", "key")
_VALUE_FIELDS: Final = ("value", "right")
_ASSIGNMENT_LIKE: Final = re.compile(r"declarator|declaration|definition|assignment|binding")
_FUNCTION_LIKE: Final = re.compile(
    r"^(?:function|method|func|fun|constructor|local_function)\w*"
    r"(?:declaration|definition|item|_statement)$"
)
_BOUND_FUNCTIONS: Final = frozenset({"arrow_function", "function_expression", "function", "generator_function"})
"""Function expressions, scopes of their own where a name is bound to them (``const load = () => ...``)."""
_WRAPPERS: Final = frozenset({"parenthesized_expression", "as_expression", "satisfies_expression",
                              "type_assertion", "non_null_expression"})  # fmt: skip
_UI_ATTRIBUTES: Final = frozenset({
    "placeholder", "title", "alt", "label", "helpertext", "tooltip", "description", "hint", "caption",
    "emptytext", "emptymessage", "subtitle", "heading", "message",
})  # fmt: skip
"""JSX attributes whose value is text the interface shows, never data the code uses."""
_CLASSES: Final = frozenset({"class_declaration", "class", "abstract_class_declaration"})
_JS_LANGUAGES: Final = frozenset({Language.JAVASCRIPT, Language.TYPESCRIPT})
_PARENS: Final = re.compile(r"\([^()]*\)")
_IDENTIFIER_TYPES: Final = ("identifier", "simple_identifier", "variable_name", "constant", "name")
_COMPOSITE_LITERALS: Final = frozenset({"composite_literal", "struct_expression"})


def treesitter_available(language: Language | str) -> bool:
    try:
        return _parser_for(Language(language)) is not None
    except ValueError:
        return False


@lru_cache(maxsize=32)
def _parser_for(language: Language) -> Parser | None:
    spec = _GRAMMARS.get(language)
    if spec is None:
        return None
    try:
        tree_sitter = importlib.import_module("tree_sitter")
        module = importlib.import_module(spec[0])
        parser: Parser = tree_sitter.Parser(tree_sitter.Language(getattr(module, spec[1])()))
    except (ImportError, AttributeError, ValueError, TypeError, OSError):
        return None
    return parser


class TreeSitterFrontend:
    """:class:`~lineage_scanner.analysis.code.model.Frontend` backed by tree-sitter."""

    name = "tree-sitter"

    def __init__(self, language: Language | str) -> None:
        self._language = Language(language)
        parser = _parser_for(self._language)
        if parser is None:
            raise FrontendError(f"tree-sitter grammar for {language} is not installed")
        self._parser = parser

    def parse(self, source: str, path: str) -> CodeModel:
        data = source.encode("utf-8")
        try:
            tree = self._parser.parse(data)
        except (ValueError, RuntimeError) as error:
            raise FrontendError(f"{path}: tree-sitter failed: {error}") from error
        walker = _Walker(data, self._language, source.splitlines())
        walker.walk(tree.root_node)
        return walker.model


@dataclass(slots=True)
class _Value:
    text: str | None = None
    static: bool = True
    values: list[str] = field(default_factory=list)
    keyworded: list[tuple[str, str]] = field(default_factory=list)
    names: set[str] = field(default_factory=set)
    inputs: set[int] = field(default_factory=set)
    literals: list[str] = field(default_factory=list)


class _Walker:
    def __init__(self, data: bytes, language: Language, lines: list[str]) -> None:
        self.model = CodeModel(language=language.value)
        self._data = data
        self._lines = lines
        self._seq = itertools.count(1)
        self._calls: dict[int, CallSite] = {}
        self._constants: dict[str, str] = {}
        self._scopes: list[str] = [MODULE_SCOPE]
        self._scoped: set[tuple[int, int, str]] = set()  # function expressions that opened a scope
        self._js = language in _JS_LANGUAGES
        self._interpolations = [(re.compile(p), r) for p, r in profile_for(language).interpolations]

    # ------------------------------------------------------------ driver
    def walk(self, root: Node) -> None:
        stack: list[tuple[Node, bool]] = [(root, False)]
        while stack:
            node, exiting = stack.pop()
            if exiting:
                self._exit(node)
                continue
            self._enter(node)
            stack.append((node, True))
            stack.extend((child, False) for child in reversed(node.children))

    def _enter(self, node: Node) -> None:
        if _FUNCTION_LIKE.match(node.type):
            name_node = node.child_by_field_name("name")
            name = self._text(name_node) if name_node is not None else f"<lambda:{node.start_point[0] + 1}>"
            owner = self._class_of(node) if self._js and node.type == "method_definition" else None
            self._open(name, node, owner)
        elif self._js and node.type in _BOUND_FUNCTIONS and (bound := self._bound_name(node)) is not None:
            owner, _, name = bound.rpartition(".")
            self._open(name, node, owner or None)
            self._scoped.add(_key(node))
        elif self._is_string(node) and not (self._js and self._is_ui_text(node)):
            value = self._string(node)
            if value.strip():
                self.model.literals.append(StringLiteral(value, node.start_point[0] + 1, self._scopes[-1]))

    def _exit(self, node: Node) -> None:
        if (_FUNCTION_LIKE.match(node.type) or _key(node) in self._scoped) and len(self._scopes) > 1:
            self._scopes.pop()
            return
        arguments = self._arguments_node(node)
        if arguments is not None:
            self._call(node, arguments)
        elif node.type in _COMPOSITE_LITERALS:
            self._composite(node)
        elif _ASSIGNMENT_LIKE.search(node.type):
            self._assignment(node)

    def _is_ui_text(self, node: Node) -> bool:
        """A string a user interface shows: the value of a JSX attribute such as ``placeholder`` or ``title``."""
        parent = node.parent
        while parent is not None and parent.type in ("jsx_expression", "template_string", *_WRAPPERS):
            parent = parent.parent
        if parent is None or parent.type != "jsx_attribute" or not parent.children:
            return False
        attribute = self._text(parent.children[0]).lower()
        return attribute in _UI_ATTRIBUTES or attribute.startswith("aria-")

    def _open(self, name: str, node: Node, owner: str | None) -> None:
        """Enter the scope of a function: ``name`` in the enclosing scope, ``owner.name`` for a member."""
        qualified = f"{owner}.{name}" if owner else name
        scope = qualified if self._scopes[-1] == MODULE_SCOPE else f"{self._scopes[-1]}.{qualified}"
        self._scopes.append(scope)
        function = FunctionDef(scope=scope, name=name, line=node.start_point[0] + 1, class_name=owner)
        self.model.functions.append(function)

    def _class_of(self, node: Node) -> str | None:
        """The name of the class a method is defined in."""
        parent = node.parent
        while parent is not None and parent.type not in _CLASSES:
            parent = parent.parent
        name = parent.child_by_field_name("name") if parent is not None else None
        return self._text(name) or None if name is not None else None

    def _bound_name(self, node: Node) -> str | None:
        """The name a function expression is bound to: a variable, a property of an object bound to a name
        (``usersApi.getUser``), the target of an assignment, a field of a class; ``None`` for a callback."""
        parent = node.parent
        while parent is not None and parent.type in _WRAPPERS:
            node, parent = parent, parent.parent
        if parent is None:
            return None
        if parent.type == "variable_declarator" and parent.child_by_field_name("value") == node:
            return self._identifier(parent.child_by_field_name("name"))
        if parent.type == "pair" and parent.child_by_field_name("value") == node:
            key = self._identifier(parent.child_by_field_name("key"))
            owner = self._owner_of(parent.parent)
            return f"{owner}.{key}" if owner and key else key
        if parent.type == "assignment_expression" and parent.child_by_field_name("right") == node:
            left = self._text(parent.child_by_field_name("left")).removeprefix("this.")
            return left if re.fullmatch(r"[\w$]+(?:\.[\w$]+)*", left) else None
        if parent.type in ("public_field_definition", "field_definition"):
            field_name = self._identifier(parent.child_by_field_name("name") or parent.child_by_field_name("property"))
            owner = self._class_of(parent)
            return f"{owner}.{field_name}" if owner and field_name else field_name
        return None

    def _owner_of(self, node: Node | None) -> str | None:
        """The name an object literal is bound to (``export const usersApi = { ... }``)."""
        if node is None or node.type != "object":
            return None
        parent = node.parent
        while parent is not None and parent.type in _WRAPPERS:
            node, parent = parent, parent.parent
        if parent is None:
            return None
        if parent.type == "variable_declarator":
            return self._identifier(parent.child_by_field_name("name"))
        if parent.type == "pair":
            key = self._identifier(parent.child_by_field_name("key"))
            owner = self._owner_of(parent.parent)
            return f"{owner}.{key}" if owner and key else key
        if parent.type == "assignment_expression":
            left = self._text(parent.child_by_field_name("left"))
            return left if re.fullmatch(r"[\w$]+(?:\.[\w$]+)*", left) else None
        return None

    def _identifier(self, node: Node | None) -> str | None:
        text = self._text(node).strip("'\"`") if node is not None else ""
        return text if re.fullmatch(r"[\w$]+", text) else None

    # ------------------------------------------------------------- nodes
    def _text(self, node: Node | None) -> str:
        if node is None:
            return ""
        return self._data[node.start_byte : node.end_byte].decode("utf-8", errors="replace")

    def _is_string(self, node: Node) -> bool:
        kind = node.type
        if "string" not in kind or any(part in kind for part in _STRING_EXCLUDE):
            return False
        parent = node.parent
        return parent is None or "string" not in parent.type or parent.type.endswith("_expression")

    def _string(self, node: Node) -> str:
        body = literal_body(self._text(node).strip())
        for pattern, replacement in self._interpolations:
            body = pattern.sub(replacement, body)
        return body

    def _arguments_node(self, node: Node) -> Node | None:
        if node.type in _ARGUMENT_CONTAINERS or self._is_string(node):
            return None
        candidate = node.child_by_field_name("arguments")
        if candidate is not None:
            return candidate
        for child in node.children:
            if child.type in _ARGUMENT_CONTAINERS:
                return child
        return None

    def _call(self, node: Node, arguments_node: Node) -> None:
        prefix = self._data[node.start_byte : arguments_node.start_byte].decode("utf-8", errors="replace")
        if not prefix.strip() or prefix.strip().endswith(("=>", "->")):
            return
        callee = _strip_parens(prefix)
        receiver = self._receiver_call(node, arguments_node)
        arguments = tuple(self._arguments(arguments_node))
        names = {callee.split(".", 1)[0]} if "." in callee else set()
        inputs: set[int] = set()
        if receiver is not None:
            names |= receiver.names
            inputs |= {receiver.id, *receiver.inputs}
        for argument in arguments:
            names |= argument.names
            inputs |= argument.inputs
        line = node.start_point[0] + 1
        call = CallSite(
            id=next(self._seq),
            callee=callee,
            arguments=arguments,
            line=line,
            column=node.start_point[1],
            scope=self._scopes[-1],
            receiver_arguments=receiver.arguments if receiver is not None else (),
            names=frozenset(names),
            inputs=frozenset(inputs),
            text=self._lines[line - 1].strip() if line <= len(self._lines) else "",
            via_attribute="." in callee,
        )
        self._calls[node.id] = call
        self.model.calls.append(call)

    def _composite(self, node: Node) -> None:
        """Go ``pkg.Type{Field: value}`` / Rust ``Type { field: value }`` literals act as calls."""
        type_node = node.child_by_field_name("type") or node.child_by_field_name("name")
        body = node.child_by_field_name("body")
        if type_node is None or body is None:
            return
        value = _Value()
        self._collect_pairs(body, value)
        arguments = tuple(
            Argument(value=text, keyword=key, line=node.start_point[0] + 1, literals=(text,))
            for key, text in value.keyworded
        )
        line = node.start_point[0] + 1
        call = CallSite(
            id=next(self._seq),
            callee=normalize_callee(self._text(type_node)),
            arguments=arguments,
            line=line,
            column=node.start_point[1],
            scope=self._scopes[-1],
            names=frozenset(value.names),
            inputs=frozenset(value.inputs),
            text=self._lines[line - 1].strip() if line <= len(self._lines) else "",
            via_attribute=True,
        )
        self._calls[node.id] = call
        self.model.calls.append(call)

    def _receiver_call(self, node: Node, arguments_node: Node) -> CallSite | None:
        best: CallSite | None = None
        best_end = -1
        for child in _descendants(node, arguments_node.start_byte):
            call = self._calls.get(child.id)
            if call is not None and child.start_byte == node.start_byte and child.end_byte > best_end:
                best, best_end = call, child.end_byte
        return best

    def _arguments(self, container: Node) -> Iterator[Argument]:
        position = 0
        for child in container.named_children:
            if child.type in {"comment", "line_comment", "block_comment"}:
                continue
            keyword, value_node = self._split_argument(child)
            value = self._eval(value_node)
            line = child.start_point[0] + 1
            for key, text in value.keyworded:
                yield Argument(value=text, position=position, keyword=key, line=line, literals=(text,))
            yield Argument(
                value=value.text,
                position=None if keyword else position,
                keyword=keyword,
                values=tuple(value.values),
                static=value.static and value.text is not None,
                names=frozenset(value.names),
                inputs=frozenset(value.inputs),
                expression=self._text(value_node)[:80],
                line=line,
                literals=tuple(value.literals),
            )
            if keyword is None:
                position += 1

    def _split_argument(self, node: Node) -> tuple[str | None, Node]:
        if node.type not in _ARGUMENT_WRAPPERS:
            return None, node
        name_node = next((node.child_by_field_name(f) for f in _NAME_FIELDS if node.child_by_field_name(f)), None)
        value_node = next((node.child_by_field_name(f) for f in _VALUE_FIELDS if node.child_by_field_name(f)), None)
        named = node.named_children
        if value_node is None and named:
            value_node = named[-1]
        if name_node is None and len(named) >= 2 and any(c.type in {"=", ":"} for c in node.children):
            name_node = named[0]
        if name_node is None and node.child_by_field_name("name_colon") is not None:
            name_node = node.child_by_field_name("name_colon")
        keyword = self._text(name_node).strip().rstrip(":").strip() if name_node is not None else None
        return (keyword or None), (value_node or node)

    # --------------------------------------------------------- evaluation
    def _eval(self, node: Node) -> _Value:
        result = _Value()
        if self._is_string(node):
            text = self._string(node)
            result.text = text
            result.literals.append(text)
            result.static = "{" not in text
            return result
        call = self._calls.get(node.id)
        if call is not None:
            key = call.callee.lower()
            if key in LIST_WRAPPERS or ".".join(key.split(".")[-2:]) in LIST_WRAPPERS:
                result.values.extend(v for a in call.arguments for v in a.candidates)
                result.literals.extend(lit for a in call.arguments for lit in a.literals)
                result.static = False
                return result
            wrapped = wrapper_value(call)
            if wrapped is not None:
                result.text, result.static = wrapped
            else:
                result.inputs.add(call.id)
                result.static = False
            result.names |= call.names
            return result
        kind = node.type
        if kind.endswith(_IDENTIFIER_TYPES) or kind in _IDENTIFIER_TYPES:
            name = self._text(node).strip()
            result.names.add(name)
            constant = self._constants.get(name)
            result.text = constant
            result.static = constant is not None
            return result
        if any(token in kind for token in ("array", "list", "collection", "tuple")):
            for child in node.named_children:
                if self._is_string(child):
                    result.values.append(self._string(child))
                    result.literals.append(result.values[-1])
            return result
        if any(token in kind for token in ("object", "map", "dictionary", "hash", "composite_literal", "initializer")):
            self._collect_pairs(node, result)
            return result
        if "binary" in kind or "concatenat" in kind:
            return self._concat(node)
        named = node.named_children
        if len(named) == 1:
            return self._eval(named[0])
        result.static = False
        result.names |= self._identifiers(node)
        result.inputs |= {c.id for c in self._nested_calls(node)}
        return result

    def _nested_calls(self, node: Node) -> Iterator[CallSite]:
        for child in _descendants(node, node.end_byte):
            call = self._calls.get(child.id)
            if call is not None:
                yield call

    def _concat(self, node: Node) -> _Value:
        result = _Value()
        pieces: list[str] = []
        for child in node.named_children:
            part = self._eval(child)
            result.names |= part.names
            result.inputs |= part.inputs
            result.literals.extend(part.literals)
            if part.text is None:
                pieces.append("{" + self._text(child)[:40] + "}")
                result.static = False
            else:
                pieces.append(part.text)
                result.static = result.static and part.static
        result.text = "".join(pieces) if any(p for p in pieces) else None
        return result

    def _collect_pairs(self, node: Node, result: _Value) -> None:
        for child in node.named_children:
            keyword, value_node = self._split_argument(child)
            if keyword is None and len(child.named_children) >= 2:
                keyword = self._text(child.named_children[0]).strip("\"' ")
                value_node = child.named_children[-1]
            if keyword is None:
                if child.type not in _ARGUMENT_WRAPPERS:
                    self._collect_pairs(child, result)
                continue
            value = self._eval(value_node)
            if value.text is not None:
                result.keyworded.append((keyword.strip("\"' "), value.text))
            result.names |= value.names
            result.inputs |= value.inputs

    def _identifiers(self, node: Node) -> set[str]:
        names: set[str] = set()
        for child in _descendants(node, node.end_byte):
            if child.type in _IDENTIFIER_TYPES or child.type.endswith("identifier"):
                names.add(self._text(child))
        return names

    # -------------------------------------------------------- assignments
    def _assignment(self, node: Node) -> None:
        name_node = next((node.child_by_field_name(f) for f in _NAME_FIELDS if node.child_by_field_name(f)), None)
        value_node = next((node.child_by_field_name(f) for f in _VALUE_FIELDS if node.child_by_field_name(f)), None)
        if name_node is None or value_node is None:
            name_node, value_node = self._assignment_by_tokens(node)
        if name_node is None or value_node is None:
            return
        if name_node.type.endswith("list") and name_node.named_children:
            name_node = name_node.named_children[0]
        if value_node.type.endswith("list") and value_node.named_children:
            value_node = value_node.named_children[0]
        target = normalize_callee(self._text(name_node).split(":")[0].strip())
        if not target or len(target) > 80:
            return
        value = self._eval(value_node)
        if value.text is not None and not value.inputs:
            self._constants[target] = value.text
        else:
            self._constants.pop(target, None)
        self.model.assignments.append(
            Assignment(
                id=next(self._seq),
                targets=(target,),
                scope=self._scopes[-1],
                names=frozenset(value.names),
                inputs=frozenset(value.inputs),
                value=value.text if value.static else None,
                line=node.start_point[0] + 1,
            )
        )

    @staticmethod
    def _assignment_by_tokens(node: Node) -> tuple[Node | None, Node | None]:
        name_node: Node | None = None
        for index, child in enumerate(node.children):
            if child.type == "=":
                rest = [c for c in node.children[index + 1 :] if c.is_named]
                return name_node, (rest[0] if rest else None)
            if child.is_named and (child.type in _IDENTIFIER_TYPES or "identifier" in child.type):
                name_node = child
            elif child.is_named and child.type in {"variable_declaration", "variable_declarator"}:
                name_node = child.child_by_field_name("name") or (
                    child.named_children[0] if child.named_children else None
                )
        return None, None


def _descendants(node: Node, limit: int) -> Iterator[Node]:
    stack: list[Any] = list(node.children)
    while stack:
        current = stack.pop()
        if current.start_byte >= limit:
            continue
        yield current
        stack.extend(current.children)


def _strip_parens(prefix: str) -> str:
    text = prefix
    while True:
        reduced = _PARENS.sub("\x00", text)
        if reduced == text:
            break
        text = reduced
    return normalize_callee(text.replace("\x00", "()"))


def _key(node: Node) -> tuple[int, int, str]:
    return node.start_byte, node.end_byte, node.type
