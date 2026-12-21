"""The routes of Express applications (JavaScript, TypeScript).

Express declares routes with calls: ``router.get("/:id", auth, handler)``. The router is mounted under a prefix in
another module (``app.use("/users", users)``) and the handler is often a function of a third one. So routers and
handlers are values here, followed through ``require`` and ``import``, exports, variables, members of objects and
classes, and functions that return a router (``createRouter(deps)``) or are given one (``require("./routes")(app)``).

Reading starts at the modules that name Express or register paths, and loads others only as those lead to them. Modules
are parsed with tree-sitter, never run; without its grammar an application has no routes here, and its calls stay the
plain ``endpoint.js`` findings of the rules.
"""

from __future__ import annotations

import posixpath
import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Final

from lineage_scanner.analysis.code.frontends.syntax import literal_body
from lineage_scanner.analysis.code.frontends.treesitter import (
    SyntaxTree,
    node_key,
    parameter_nodes,
    pattern_names,
    syntax_tree,
)
from lineage_scanner.analysis.code.model import MODULE_SCOPE
from lineage_scanner.analysis.code.modules import common_prefix, module_name
from lineage_scanner.analysis.code.route import Route
from lineage_scanner.discovery.files import is_test_path
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import SchemaField, unique_fields

if TYPE_CHECKING:
    from tree_sitter import Node

EXPRESS_HINT: Final = re.compile(r"""['"]express['"]""")
_REGISTERS: Final = re.compile(r"""\.(?:get|post|put|patch|delete|all|use|route)\(\s*['"`]/""")
"""What a module may do to an application another one creates, without naming Express."""
_EXTENSIONS: Final = (".ts", ".tsx", ".js", ".jsx", ".mts", ".cts", ".mjs", ".cjs")
_TYPESCRIPT: Final = frozenset({".ts", ".tsx", ".mts", ".cts"})
_ALIAS: Final = re.compile(r"^(?:@/|~/|#/?|(?=src/))")
"""How projects name their own root in imports (``paths`` of tsconfig.json)."""
_VERBS: Final = frozenset({"get", "post", "put", "patch", "delete", "head", "options"})
_ALL: Final = ("GET", "POST", "PUT", "PATCH", "DELETE")
"""What ``all`` answers."""
_CHAINED: Final = _VERBS | {"all", "use", "param", "set", "enable", "disable"}
"""Methods of a router that return the router."""
_FACTORIES: Final = frozenset({"express", "express.Router", "express.default", "express.default.Router"})
_FUNCTIONS: Final = frozenset({
    "arrow_function", "function_expression", "function_declaration", "generator_function",
    "generator_function_declaration", "method_definition",
})  # fmt: skip
_CLASSES: Final = frozenset({"class_declaration", "class", "abstract_class_declaration"})
_TRANSPARENT: Final = frozenset({
    "parenthesized_expression", "as_expression", "satisfies_expression", "non_null_expression", "await_expression",
})  # fmt: skip
_REPLIES: Final = frozenset({"json", "jsonp", "send"})
_MAX_DEPTH: Final = 24
_MAX_SOURCE: Final = 512 * 1024
"""Longer modules are bundles."""
_MAX_MOUNTS: Final = 8


# -------------------------------------------------------------------------------------------- values
@dataclass(frozen=True, slots=True)
class _External:
    """Something of a package: ``express.Router``."""

    name: str


@dataclass(frozen=True, slots=True)
class _Router:
    """A router, by the call that creates it or the parameter that is given one."""

    module: str
    at: tuple[int, int, str]
    given: bool = False
    made: tuple[tuple[str, tuple[int, int, str]], ...] = ()
    """The calls that made it, where a function or a class creates it: each call another router."""


@dataclass(frozen=True, slots=True)
class _Code:
    """A function, class, object or string of a module: its node."""

    module: _Module
    node: Node


@dataclass(frozen=True, slots=True)
class _Instance:
    module: _Module
    node: Node
    """The class."""
    made: tuple[str, tuple[int, int, str]] | None = None
    """The ``new`` that creates it (``None``: ``this``, any instance)."""


@dataclass(frozen=True, slots=True)
class _Namespace:
    module: _Module


type _Value = _External | _Router | _Code | _Instance | _Namespace


@dataclass(frozen=True, slots=True)
class _Import:
    specifier: str
    name: str
    """``default``, ``*`` or the name imported."""


@dataclass(frozen=True, slots=True)
class _Part:
    """A name a pattern takes out of a value: ``Router`` of ``const { Router } = require("express")``."""

    value: Node
    name: str


@dataclass(frozen=True, slots=True)
class _Parameter:
    function: Node
    node: Node


type _Binding = Node | _Import | _Part | _Parameter


@dataclass(eq=False, slots=True)
class _Module:
    path: str
    name: str
    tree: SyntaxTree
    bindings: dict[tuple[int, int, str], dict[str, _Binding]] = field(default_factory=lambda: defaultdict(dict))
    """By the function they are in, or the module."""
    exports: dict[str, Node | _Import] = field(default_factory=dict)
    """``=`` is what ``module.exports`` is set to."""
    members: dict[str, dict[str, Node]] = field(default_factory=lambda: defaultdict(dict))
    """What members of a name are set to: ``users.list = ...``."""
    fields: dict[tuple[int, int, str], dict[str, list[Node]]] = field(default_factory=dict)
    """By class: what its methods set (``this.router = Router()``)."""
    stars: list[str] = field(default_factory=list)
    calls: list[Node] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ExpressRoutes:
    routes: tuple[Route, ...] = ()
    registered: tuple[tuple[str, int], ...] = ()
    """``(module, line)`` of the calls that are explained: they register the routes, or mount a router."""


def express_routes(sources: Mapping[str, str]) -> ExpressRoutes:
    """The routes the JavaScript and TypeScript modules ``sources`` (path, content) register."""
    code = {p: source for p, source in sources.items() if len(source) <= _MAX_SOURCE and not is_test_path(p)}
    if not any(EXPRESS_HINT.search(source) for source in code.values()):
        return ExpressRoutes()
    seeds = [path for path, source in code.items() if EXPRESS_HINT.search(source) or _REGISTERS.search(source)]
    return _Application(code).routes(sorted(seeds))


class _Application:
    def __init__(self, sources: Mapping[str, str]) -> None:
        self._sources = sources
        self._modules: dict[str, _Module | None] = {}
        self._pending: list[_Module] = []
        self._by_name: dict[str, list[str]] = defaultdict(list)
        for path in sources:
            self._by_name[posixpath.basename(path)].append(path)
        self._mounts: dict[_Router, dict[tuple[_Router, str], None]] = defaultdict(dict)
        self._handlers: list[tuple[_Router, Route]] = []
        self._calls: list[tuple[str, int, _Router]] = []
        self._known: dict[tuple[str, tuple[int, int, str]], _Value | None] = {}
        self._guessed: dict[tuple[str, tuple[int, int, str]], _Value | None] = {}  # without loading modules
        self._loads = True
        self._instances: dict[_Router, dict[_Router, None]] = defaultdict(dict)
        """A router as the function or the class that creates it knows it -> the routers its calls made."""
        self._arguments: dict[_Router, dict[tuple[str, tuple[int, int, str]], tuple[_Module, Node]]] = defaultdict(dict)
        """What a parameter is given, besides routers, by the argument."""
        self._registrations: list[tuple[_Module, _Router, tuple[str, ...], int, Node, list[Node]]] = []
        """Verbs called on a router, read when it is known what the parameters around them are given."""

    def routes(self, seeds: Iterable[str]) -> ExpressRoutes:
        for path in seeds:
            self._load(path)
        while self._pending or self._registrations:
            while self._pending:
                module = self._pending.pop(0)
                for call in module.calls:
                    self._register(module, call)
            self._known.clear()  # parameters are known by now
            registrations, self._registrations = self._registrations, []
            for registration in registrations:
                self._route(*registration)
        found: list[Route] = []
        reached: dict[_Router, list[str]] = {}
        for router, route in self._handlers:
            if router not in reached:
                reached[router] = list(dict.fromkeys(self._prefixes(router)))
            found.extend(_at(route, _joined(prefix, route.path)) for prefix in reached[router])
        lines = {(name, line) for name, line, router in self._calls if not router.given or reached.get(router)}
        return ExpressRoutes(tuple(dict.fromkeys(found)), tuple(sorted(lines)))

    def _prefixes(self, router: _Router, seen: tuple[_Router, ...] = ()) -> Iterator[str]:
        instances = [r for r in self._instances.get(router, ()) if r not in seen]
        for instance in instances:
            yield from self._prefixes(instance, (*seen, router))
        parents = [m for m in self._mounts.get(router, ()) if m[0] not in seen and len(seen) < _MAX_MOUNTS]
        if instances and not parents:
            return
        if not parents and not router.given:  # a parameter nothing is known to be given to is no router
            yield ""
        for parent, at in parents:
            for above in self._prefixes(parent, (*seen, router)):
                yield above + at

    # ------------------------------------------------------------------------------------ registrations
    def _register(self, module: _Module, call: Node) -> None:
        function, arguments = call.child_by_field_name("function"), _arguments(call)
        if call.type == "new_expression" or function is None or function.type != "member_expression":
            self._given(module, call, arguments)
            return
        method = _text(function.child_by_field_name("property"))
        if method not in _VERBS and method not in ("use", "all"):
            self._given(module, call, arguments)
            return
        target = function.child_by_field_name("object")
        if target is None or not arguments:
            return
        chained = self._route_call(module, target)
        if chained is None and method != "use" and (len(arguments) < 2 or not _is_path(arguments[0])):
            return  # cache.get(key), app.get("setting")
        router = self._router(module, chained[0] if chained is not None else target)
        if router is None:
            self._given(module, call, arguments)
            return
        line = call.start_point[0] + 1
        if method == "use":
            self._mount(module, router, arguments, line)
            return
        methods = _ALL if method == "all" else (method.upper(),)
        at = chained[1] if chained is not None else arguments[0]
        self._registrations.append((module, router, methods, line, at, arguments if chained else arguments[1:]))

    def _route(
        self, module: _Module, router: _Router, methods: tuple[str, ...], line: int, at: Node, arguments: list[Node]
    ) -> None:
        paths, handlers = self._texts(module, at), _flat(arguments)
        if not paths or not handlers:  # app.get("setting"), a regular expression
            return
        route = self._handled(module, handlers[-1], line, methods)
        self._calls.append((module.name, line, router))
        self._handlers.extend((router, replace(route, path=path)) for path in paths)

    def _mount(self, module: _Module, router: _Router, arguments: list[Node], line: int) -> None:
        given = _flat(arguments)
        children = [(a, child) for a in given if (child := self._router(module, a)) is not None]
        if not children:
            return
        first = arguments[0]
        paths = [""] if _flat([first])[0] == children[0][0] else self._texts(module, first) or [""]
        for _, child in children:
            for path in paths:
                self._mounts[child][(router, _joined("", path))] = None
        self._calls.append((module.name, line, router))

    def _given(self, module: _Module, call: Node, arguments: list[Node]) -> None:
        """A router given to a function or a class of the code base is the router its parameter is."""
        named = [(i, a) for i, a in enumerate(arguments) if a.type in ("identifier", "member_expression", "this")]
        self._guessed.clear()
        self._loads = False  # most arguments are no router: no reason to read the module they come from
        routers = [(i, r) for i, a in named if (r := self._router(module, a)) is not None]
        self._loads = True
        callee = call.child_by_field_name("function") or call.child_by_field_name("constructor")
        if not routers or callee is None:
            return
        value = self._value(module, callee)
        if not isinstance(value, _Code):
            return
        function = _constructor(value.node) if value.node.type in _CLASSES else value.node
        if function is None or function.type not in _FUNCTIONS:
            return
        parameters = parameter_nodes(function)
        for index, router in routers:
            if index < len(parameters) and parameters[index].type == "identifier":
                child = _Router(value.module.path, node_key(parameters[index]), given=True)
                self._mounts[child][(router, "")] = None
        for index, argument in enumerate(arguments[: len(parameters)]):
            if index not in dict(routers) and parameters[index].type == "identifier":
                parameter = _Router(value.module.path, node_key(parameters[index]), given=True)
                self._arguments[parameter][(module.path, node_key(argument))] = (module, argument)

    def _route_call(self, module: _Module, node: Node) -> tuple[Node, Node] | None:
        """The router and the path of ``router.route(path)``, below the verbs chained to it."""
        while node.type == "call_expression":
            function, arguments = node.child_by_field_name("function"), _arguments(node)
            on = function.child_by_field_name("object") if function is not None else None
            if function is None or on is None:
                return None
            name = _text(function.child_by_field_name("property"))
            if name == "route" and arguments:
                return on, arguments[0]
            if name not in _VERBS and name != "all":
                return None
            node = on
        value = module.bindings and self._bound(module, node) if node.type == "identifier" else None
        if isinstance(value, tuple) and value[1].type == "call_expression":  # const users = router.route("/users")
            return self._route_call(value[0], value[1])
        return None

    def _bound(self, module: _Module, node: Node) -> tuple[_Module, Node] | None:
        found = _lookup(module, node, _text(node))
        return (module, found) if found is not None and not isinstance(found, _Import | _Part | _Parameter) else None

    def _handled(self, module: _Module, node: Node, line: int, methods: tuple[str, ...]) -> Route:
        found = self._handler(module, node)
        if found is None:
            return Route(module.name, "", methods, "", line=line)
        owner, function = found
        scope = owner.tree.scope(function)
        if scope == MODULE_SCOPE:
            return Route(module.name, "", methods, "", line=line)
        return _exchange(Route(owner.name, f"{owner.name}.{scope}", methods, ""), function, self, owner)

    def _handler(self, module: _Module, node: Node, depth: int = 0) -> tuple[_Module, Node] | None:
        """The function that handles a route: given itself, by name, or wrapped (``asyncHandler(list)``)."""
        node = _bare(node)
        if node.type == "call_expression" and depth < 4:
            function = node.child_by_field_name("function")
            if function is not None and _text(function.child_by_field_name("property")) == "bind":
                bound = function.child_by_field_name("object")
                return self._handler(module, bound, depth + 1) if bound is not None else None
            for argument in reversed(_flat(_arguments(node))):
                if (wrapped := self._handler(module, argument, depth + 1)) is not None:
                    return wrapped
        value = self._value(module, node)
        if isinstance(value, _Code) and value.node.type in _FUNCTIONS:
            return value.module, value.node
        return None

    # ------------------------------------------------------------------------------------------- values
    def _router(self, module: _Module, node: Node) -> _Router | None:
        value = self._value(module, node)
        return value if isinstance(value, _Router) else None

    def _value(self, module: _Module, node: Node, depth: int = 0) -> _Value | None:
        """What an expression stands for, where it is a router or leads to one or to a handler."""
        node = _bare(node)
        key = (module.path, node_key(node))
        known = self._known if self._loads else self._guessed
        if key in known:
            return known[key]
        if depth > _MAX_DEPTH:
            return None
        known[key] = None  # what is defined by itself stands for nothing; each expression is read once
        known[key] = value = self._read(module, node, depth + 1)
        return value

    def _read(self, module: _Module, node: Node, depth: int) -> _Value | None:
        kind = node.type
        if kind in _FUNCTIONS or kind in _CLASSES or kind in ("object", "string", "template_string"):
            return _Code(module, node)
        if kind in ("identifier", "shorthand_property_identifier"):
            return self._named(module, node, _text(node), depth)
        if kind == "this":
            owner = _around(node, _CLASSES)
            return _Instance(module, owner) if owner is not None else None
        if kind == "assignment_expression":
            right = node.child_by_field_name("right")
            return self._value(module, right, depth) if right is not None else None
        if kind == "member_expression":
            target = node.child_by_field_name("object")
            if target is not None and _text(target) in ("module.exports", "exports"):
                return self._exported(module, _text(node.child_by_field_name("property")), depth)
            value = self._value(module, target, depth) if target is not None else None
            return self._member(value, _text(node.child_by_field_name("property")), depth) if value else None
        if kind in ("call_expression", "new_expression"):
            return self._made(module, node, depth)
        return None

    def _named(self, module: _Module, node: Node, name: str, depth: int) -> _Value | None:
        found = _lookup(module, node, name)
        if isinstance(found, _Import):
            return self._imported(module, found, depth)
        if isinstance(found, _Part):
            value = self._value(module, found.value, depth)
            return self._member(value, found.name, depth) if value else None
        if isinstance(found, _Parameter):
            parameter = _Router(module.path, node_key(found.node), given=True)
            given = self._arguments.get(parameter, {})
            values = {self._value(*argument, depth) for argument in given.values()}
            if len(values) > 1:  # what each call gives is another value
                return None
            return next(iter(values), parameter)
        return self._value(module, found, depth) if found is not None else None

    def _made(self, module: _Module, node: Node, depth: int) -> _Value | None:
        """What a call returns, or ``new`` creates."""
        callee = node.child_by_field_name("function") or node.child_by_field_name("constructor")
        if callee is None:
            return None
        arguments = _arguments(node)
        if callee.type == "identifier" and _text(callee) == "require" and arguments:
            specifier = literal_body(_text(arguments[0]))
            return self._imported(module, _Import(specifier, "="), depth)
        if callee.type == "member_expression" and _text(callee.child_by_field_name("property")) in _CHAINED:
            on = callee.child_by_field_name("object")
            value = self._value(module, on, depth) if on is not None else None
            if isinstance(value, _Router):
                return value
        value = self._value(module, callee, depth)
        if isinstance(value, _External) and value.name in _FACTORIES:
            return _Router(module.path, node_key(node))
        result: _Value | None = None
        if isinstance(value, _Code) and value.node.type in _CLASSES:
            result = _Instance(value.module, value.node, (module.path, node_key(node)))
        elif isinstance(value, _Code) and value.node.type in _FUNCTIONS:
            results = (self._value(value.module, returned, depth) for returned in _returned(value.node))
            result = next((r for r in results if r is not None), None)
            result = self._own(result, value.module, value.node, (module.path, node_key(node)))
        if result is None or isinstance(result, _Code):
            for argument in reversed(arguments):
                if _bare(argument).type in _FUNCTIONS:  # const list = asyncHandler(async (req, res) => ...)
                    return _Code(module, _bare(argument))
        return result

    def _own(
        self, value: _Value | None, module: _Module, node: Node, call: tuple[str, tuple[int, int, str]]
    ) -> _Value | None:
        """The router a call made, where ``node`` - a function, a class - creates one each time."""
        if not isinstance(value, _Router) or value.given or value.module != module.path:
            return value
        if not (node.start_byte <= value.at[0] and value.at[1] <= node.end_byte) or len(value.made) >= _MAX_MOUNTS:
            return value
        made = replace(value, made=(*value.made, call))
        self._instances[value][made] = None
        return made

    def _member(self, value: _Value, name: str, depth: int) -> _Value | None:
        if isinstance(value, _External):
            return _External(f"{value.name}.{name}")
        if isinstance(value, _Namespace):
            return self._exported(value.module, name, depth)
        if isinstance(value, _Instance):
            found = self._field(value, name, depth)
            return self._own(found, value.module, value.node, value.made) if value.made is not None else found
        if isinstance(value, _Code) and value.node.type in ("object", *_FUNCTIONS):
            given = value.module.members.get(_owner(value.node), {}).get(name)
            if given is not None:
                return self._value(value.module, given, depth)
        if isinstance(value, _Code) and value.node.type == "object":
            for pair in value.node.named_children:
                if pair.type == "shorthand_property_identifier" and _text(pair) == name:
                    return self._named(value.module, value.node, name, depth)
                if pair.type == "method_definition" and _text(pair.child_by_field_name("name")) == name:
                    return _Code(value.module, pair)
                if pair.type == "pair" and _text(pair.child_by_field_name("key")).strip("'\"") == name:
                    member = pair.child_by_field_name("value")
                    return self._value(value.module, member, depth) if member is not None else None
        if isinstance(value, _Code) and value.node.type in _CLASSES:  # a static member
            return self._field(_Instance(value.module, value.node), name, depth)
        return None

    def _field(self, value: _Instance, name: str, depth: int) -> _Value | None:
        """A member of an instance: a method, a field, or what a method sets (``this.router = Router()``)."""
        body = value.node.child_by_field_name("body")
        for member in body.named_children if body is not None else ():
            called = member.child_by_field_name("name") or member.child_by_field_name("property")
            if _text(called) != name:
                continue
            if member.type == "method_definition":
                if any(child.type == "get" for child in member.children):
                    results = (self._value(value.module, r, depth) for r in _returned(member))
                    return next((r for r in results if r is not None), None)
                return _Code(value.module, member)
            given = member.child_by_field_name("value")
            if given is not None and (found := self._value(value.module, given, depth)) is not None:
                return found
        static = value.module.members.get(_text(value.node.child_by_field_name("name")), {}).get(name)
        if static is not None and (found := self._value(value.module, static, depth)) is not None:
            return found  # Server.instance = new Server()
        for right in value.module.fields.get(node_key(value.node), {}).get(name, ()):
            if (found := self._value(value.module, right, depth)) is not None:
                return found
        constructor = _constructor(value.node)
        for parameter in parameter_nodes(constructor) if constructor is not None else ():
            if _text(parameter) == name:  # constructor(private readonly app: Application)
                return _Router(value.module.path, node_key(parameter), given=True)
        heritage = next((c for c in value.node.children if c.type == "class_heritage"), None)
        for base in _nodes(heritage) if heritage is not None else ():
            if base.type == "identifier":
                above = self._value(value.module, base, depth)
                if isinstance(above, _Code) and above.node.type in _CLASSES and above.node != value.node:
                    return self._field(_Instance(above.module, above.node), name, depth + 1)
        return None

    # ------------------------------------------------------------------------------------------ modules
    def _imported(self, module: _Module, found: _Import, depth: int) -> _Value | None:
        path = self._resolve(found.specifier, module.path)
        if path is None:
            name = found.specifier if found.name in ("=", "*", "default") else f"{found.specifier}.{found.name}"
            return _External(name) if found.specifier == "express" else None
        target = self._load(path)
        if target is None:
            return None
        if found.name == "*" or (found.name == "=" and "=" not in target.exports):
            return _Namespace(target)
        return self._exported(target, found.name, depth)

    def _exported(self, module: _Module, name: str, depth: int) -> _Value | None:
        if depth > _MAX_DEPTH:
            return None
        found = module.exports.get(name)
        if found is None and name == "default":
            found = module.exports.get("=")
        if isinstance(found, _Import):
            return self._imported(module, found, depth + 1)
        if found is not None:
            return self._value(module, found, depth + 1)
        whole = module.exports.get("=")
        if whole is not None and not isinstance(whole, _Import):
            value = self._value(module, whole, depth + 1)
            return self._member(value, name, depth + 1) if value is not None else None
        for specifier in module.stars:
            path = self._resolve(specifier, module.path)
            target = self._load(path) if path is not None else None
            if target is not None and (value := self._exported(target, name, depth + 1)) is not None:
                return value
        return None

    def _resolve(self, specifier: str, importer: str) -> str | None:
        """The file of the repository an import names."""
        if specifier.startswith("."):
            joined = posixpath.normpath(posixpath.join(posixpath.dirname(importer), specifier))
            return next((c for c in _candidates(joined) if c in self._sources), None)
        if not _ALIAS.match(specifier):
            return None
        tail = _ALIAS.sub("", specifier)
        here = importer.split("/")
        found = [
            path
            for candidate in _candidates(tail)
            for path in self._by_name.get(posixpath.basename(candidate), ())
            if path == candidate or path.endswith(f"/{candidate}")
        ]
        return max(found, key=lambda p: (common_prefix(p.split("/"), here), -len(p)), default=None)

    def _load(self, path: str) -> _Module | None:
        if path not in self._modules:
            if not self._loads:
                return None
            language = Language.TYPESCRIPT if posixpath.splitext(path)[1] in _TYPESCRIPT else Language.JAVASCRIPT
            tree = syntax_tree(self._sources[path], language)
            module = _read(_Module(path, module_name(path), tree)) if tree is not None else None
            self._modules[path] = module
            if module is not None:
                self._pending.append(module)
        return self._modules[path]

    # -------------------------------------------------------------------------------------------- texts
    def _texts(self, module: _Module, node: Node) -> list[str]:
        """The paths an argument gives: one, or those of an array. What only the running program knows of one (a
        prefix from the settings) is left out."""
        node = _bare(node)
        if node.type == "array":
            return [text for child in node.named_children for text in self._texts(module, child)]
        text = self._string(module, node)
        return [text] if text is not None else []

    def _string(self, module: _Module, node: Node, depth: int = 0) -> str | None:
        node = _bare(node)
        if depth > _MAX_DEPTH:
            return None
        if node.type == "string":
            return literal_body(_text(node))
        if node.type == "template_string":
            parts = []
            for child in node.named_children:
                if child.type == "template_substitution":
                    inner = child.named_children[0] if child.named_children else None
                    parts.append(self._string(module, inner, depth + 1) or "" if inner is not None else "")
                else:
                    parts.append(_text(child))
            return "".join(parts)
        if node.type == "binary_expression":
            sides = [node.child_by_field_name("left"), node.child_by_field_name("right")]
            texts = [self._string(module, side, depth + 1) for side in sides if side is not None]
            return "".join(t or "" for t in texts) if any(t is not None for t in texts) else None
        if node.type in ("identifier", "member_expression"):
            value = self._value(module, node)
            if isinstance(value, _Code) and value.node.type in ("string", "template_string"):
                return self._string(value.module, value.node, depth + 1)
        return None

    def keys(self, module: _Module, node: Node) -> tuple[str, ...]:
        """The names of an object an expression is."""
        value = self._value(module, node)
        if not isinstance(value, _Code) or value.node.type != "object":
            return ()
        names = (
            _text(child if child.type == "shorthand_property_identifier" else child.child_by_field_name("key"))
            for child in value.node.named_children
            if child.type in ("pair", "shorthand_property_identifier")
        )
        return tuple(name.strip("'\"") for name in names if not name.startswith("["))


# --------------------------------------------------------------------------------------------- requests
def _exchange(route: Route, function: Node, application: _Application, module: _Module) -> Route:
    """The route with what its handler reads of the request and answers."""
    parameters = parameter_nodes(function)
    if not parameters:
        return route
    request = parameters[0]
    inputs = tuple(_text(n) for n in pattern_names(request))
    reply = _text(parameters[1]) if len(parameters) > 1 and parameters[1].type == "identifier" else ""
    sent: dict[str, list[str]] = {"body": [], "query": []}
    response: list[str] = []
    if request.type == "object_pattern":  # ({ body: { name }, params }, res) => ...
        for pair in request.named_children:
            key, value = _text(pair.child_by_field_name("key")), pair.child_by_field_name("value")
            if key in sent and value is not None:
                sent[key].extend(_taken(value))
    parts = {f"{inputs[0]}.{part}": part for part in sent} if request.type == "identifier" else {p: p for p in sent}
    for node in _nodes(function):
        if node.type == "member_expression":
            part = parts.get(_text(node.child_by_field_name("object")).replace("?", ""))
            if part is not None and not _is_called(node):
                sent[part].append(_text(node.child_by_field_name("property")))
        elif node.type == "variable_declarator":
            name, value = node.child_by_field_name("name"), node.child_by_field_name("value")
            part = parts.get(_text(_bare(value))) if value is not None else None
            if part is not None and name is not None:
                sent[part].extend(_taken(name))
        elif node.type == "call_expression" and reply:
            called = _text(node.child_by_field_name("function"))
            arguments = _arguments(node)
            if arguments and replies(re.sub(r"\([^()]*\)", "", called), reply) and not _refuses(called):
                response.extend(application.keys(module, arguments[0]))
    return replace(
        route,
        inputs=inputs,
        reply=reply,
        parameters=unique_fields(SchemaField(name) for name in sent["query"]),
        request=unique_fields(SchemaField(name) for name in sent["body"]),
        response=unique_fields(SchemaField(name) for name in response),
    )


def _at(route: Route, path: str) -> Route:
    """The route at its full path, whose parameters are attributes too."""
    named = (SchemaField(name) for name in _PARAMETER.findall(path))
    return replace(route, path=path, parameters=unique_fields((*named, *route.parameters)))


def replies(callee: str, reply: str) -> bool:
    """Whether a call answers with data: ``res.json``, ``res.status().send``."""
    head, _, _ = callee.partition(".")
    return bool(reply) and head == reply and callee.rpartition(".")[2] in _REPLIES


def _refuses(called: str) -> bool:
    """``res.status(404).json(...)``: an error, no data."""
    return re.search(r"\.status\(\s*[45]\d\d\s*\)", called) is not None


def _taken(pattern: Node) -> Iterator[str]:
    """The names a pattern takes: ``name`` of ``{ name: title = "" }``."""
    for child in pattern.named_children if pattern.type == "object_pattern" else ():
        if child.type == "pair_pattern":
            yield _text(child.child_by_field_name("key")).strip("'\"")
        elif child.type != "rest_pattern":
            yield from (_text(name) for name in pattern_names(child))


def _is_called(node: Node) -> bool:
    parent = node.parent
    return parent is not None and parent.type == "call_expression" and parent.child_by_field_name("function") == node


_OPTIONAL: Final = re.compile(r"[{}]")
_NAMED: Final = re.compile(r":(\w+)(?:\((?:[^()\\]|\\.|\([^()]*\))*\))?[?+*]?")
_PARAMETER: Final = re.compile(r"\{(\w+)\}")
_WILDCARD: Final = re.compile(r"\*(\w*)")


def _joined(prefix: str, path: str) -> str:
    """``/users`` and ``/:id(\\d+)`` are ``/users/{id}``; a part that may be left out is there."""
    named = _NAMED.sub(lambda m: f"\x00{m.group(1)}\x01", _OPTIONAL.sub("", path))
    named = _WILDCARD.sub(lambda m: f"\x00{m.group(1) or 'wildcard'}\x01", named)
    named = named.replace("\x00", "{").replace("\x01", "}")
    return "/" + re.sub(r"/{2,}", "/", f"{prefix}/{named}").strip("/")


# ---------------------------------------------------------------------------------------------- syntax
def _read(module: _Module) -> _Module:
    """Collects what a module binds, exports and calls, in one walk."""
    for node in _nodes(module.tree.root):
        kind = node.type
        if kind in ("call_expression", "new_expression"):
            module.calls.append(node)
        elif kind == "variable_declarator":
            _declare(module, node)
        elif kind in _FUNCTIONS or kind in _CLASSES:
            name = node.child_by_field_name("name")
            if name is not None and kind != "method_definition":
                _bindings(module, node.parent).setdefault(_text(name), node)
            for parameter in parameter_nodes(node) if kind in _FUNCTIONS else ():
                for bound in pattern_names(parameter):
                    module.bindings[node_key(node)][_text(bound)] = _Parameter(node, bound)
        elif kind == "import_statement":
            _import(module, node)
        elif kind == "export_statement":
            _export(module, node)
        elif kind == "assignment_expression":
            left, right = _text(node.child_by_field_name("left")), node.child_by_field_name("right")
            if right is None:
                continue
            if left.startswith("this."):
                owner = _around(node, _CLASSES)
                if owner is not None:
                    fields = module.fields.setdefault(node_key(owner), {})
                    fields.setdefault(left.removeprefix("this."), []).append(right)
            elif left == "module.exports":
                module.exports["="] = right
            elif match := re.fullmatch(r"(?:module\.)?exports\.(\w+)", left):
                module.exports[match.group(1)] = right
            elif match := re.fullmatch(r"(\w+)\.(\w+)", left):
                module.members[match.group(1)][match.group(2)] = right
            elif re.fullmatch(r"\w+", left):  # let router; router = Router()
                _bindings(module, node).setdefault(left, right)
    for owned, members in module.members.items():  # const users = module.exports; users.list = ...
        whole = module.bindings[node_key(module.tree.root)].get(owned)
        if whole is not None and not isinstance(whole, _Import | _Part | _Parameter):
            names = _text(whole)[:200].replace(" ", "").split("=")  # exports = module.exports = {}
            if "module.exports" in names or "exports" in names:
                module.exports.update(
                    {member: node for member, node in members.items() if member not in module.exports}
                )
    return module


def _declare(module: _Module, node: Node) -> None:
    name, value = node.child_by_field_name("name"), node.child_by_field_name("value")
    if name is None or value is None:
        return
    names = _bindings(module, node)
    if name.type == "identifier":
        names[_text(name)] = value
    for child in name.named_children if name.type == "object_pattern" else ():
        key = _text(child.child_by_field_name("key")) if child.type == "pair_pattern" else ""
        for bound in pattern_names(child):
            names[_text(bound)] = _Part(value, key or _text(bound))


def _import(module: _Module, node: Node) -> None:
    source = node.child_by_field_name("source")
    names = _bindings(module, node)
    clause = next((c for c in node.named_children if c.type in ("import_clause", "import_require_clause")), None)
    if clause is not None and clause.type == "import_require_clause":  # import express = require("express")
        bound = next((c for c in clause.named_children if c.type == "identifier"), None)
        source = clause.child_by_field_name("source")
        if bound is not None and source is not None:
            names[_text(bound)] = _Import(literal_body(_text(source)), "=")
        return
    if clause is None or source is None:
        return
    specifier = literal_body(_text(source))
    for child in clause.named_children:
        if child.type == "identifier":
            names[_text(child)] = _Import(specifier, "default")
        elif child.type == "namespace_import":
            names[_text(child.named_children[0])] = _Import(specifier, "*")
        elif child.type == "named_imports":
            for name, alias in _specifiers(child):
                names[alias] = _Import(specifier, name)


def _export(module: _Module, node: Node) -> None:
    source = node.child_by_field_name("source")
    clause = next((c for c in node.named_children if c.type == "export_clause"), None)
    if source is not None:
        specifier = literal_body(_text(source))
        if clause is None:
            module.stars.append(specifier)
        else:
            module.exports.update({alias: _Import(specifier, name) for name, alias in _specifiers(clause)})
        return
    if clause is not None:
        for child in clause.named_children:
            name = child.child_by_field_name("name")
            if name is not None:
                module.exports[_text(child.child_by_field_name("alias")) or _text(name)] = name
        return
    value = node.child_by_field_name("value")
    declaration = node.child_by_field_name("declaration")
    default = any(child.type == "default" for child in node.children)
    if default or any(child.type == "=" for child in node.children):  # export default x; export = x
        whole = value or declaration or (node.named_children[-1] if node.named_children else None)
        if whole is not None:
            module.exports["default" if default else "="] = whole
        return
    if declaration is None:
        return
    name = declaration.child_by_field_name("name")
    if name is not None:
        module.exports[_text(name)] = declaration
    for child in declaration.named_children:
        if child.type == "variable_declarator":
            for bound in pattern_names(child.child_by_field_name("name") or child):
                module.exports[_text(bound)] = child.child_by_field_name("value") or bound


def _specifiers(clause: Node) -> Iterator[tuple[str, str]]:
    for child in clause.named_children:
        name = child.child_by_field_name("name")
        if name is not None:
            yield _text(name), _text(child.child_by_field_name("alias")) or _text(name)


def _bindings(module: _Module, node: Node | None) -> dict[str, _Binding]:
    owner = _around(node, _FUNCTIONS) if node is not None else None
    return module.bindings[node_key(owner if owner is not None else module.tree.root)]


def _lookup(module: _Module, node: Node, name: str) -> _Binding | None:
    """What a name is bound to where ``node`` uses it."""
    owner = _around(node, _FUNCTIONS)
    while owner is not None:
        found = module.bindings.get(node_key(owner), {}).get(name)
        if found is not None and found is not node:
            return found
        owner = _around(owner, _FUNCTIONS)
    return module.bindings.get(node_key(module.tree.root), {}).get(name)


def _owner(node: Node) -> str:
    """The name an object or a function is bound to."""
    parent = node.parent
    named = parent if parent is not None and parent.type == "variable_declarator" else node
    return _text(named.child_by_field_name("name"))


def _is_path(node: Node) -> bool:
    text = _text(node).lstrip("[\n (\"'`")
    return node.type != "string" or text.startswith(("/", "*", ":", "{")) or len(_text(node)) == 2


def _around(node: Node, kinds: frozenset[str]) -> Node | None:
    parent = node.parent
    while parent is not None and parent.type not in kinds:
        parent = parent.parent
    return parent


def _constructor(node: Node) -> Node | None:
    body = node.child_by_field_name("body")
    members = body.named_children if body is not None else []
    return next((m for m in members if _text(m.child_by_field_name("name")) == "constructor"), None)


def _returned(function: Node) -> Iterator[Node]:
    """What a function returns, its last ``return`` first (the first ones often leave early)."""
    body = function.child_by_field_name("body")
    if body is None:
        return
    if body.type != "statement_block":
        yield body
        return
    found = [
        node.named_children[0]
        for node in _nodes(body)
        if node.type == "return_statement" and node.named_children and _around(node, _FUNCTIONS) == function
    ]
    yield from reversed(found)


def _arguments(call: Node) -> list[Node]:
    container = call.child_by_field_name("arguments")
    if container is None or container.type != "arguments":
        return []
    return [child for child in container.named_children if child.type != "comment"]


def _flat(nodes: Iterable[Node]) -> list[Node]:
    return [inner for node in nodes for inner in (_flat(node.named_children) if node.type == "array" else [node])]


def _bare(node: Node) -> Node:
    while node.type in _TRANSPARENT and node.named_children:
        node = node.named_children[0]
    return node


def _nodes(root: Node) -> Iterator[Node]:
    """A node and all below it, in the order of the source."""
    stack = [root]
    while stack:
        node = stack.pop()
        yield node
        stack.extend(reversed(node.named_children))


def _candidates(path: str) -> Iterator[str]:
    stem, extension = posixpath.splitext(path)
    if extension in _EXTENSIONS:
        yield path
        yield from (stem + other for other in _EXTENSIONS)  # TypeScript imports ./users.js for ./users.ts
    yield from (path + extension for extension in _EXTENSIONS)
    yield from (f"{path}/index{extension}" for extension in _EXTENSIONS)


def _text(node: Node | None) -> str:
    return node.text.decode("utf-8", "replace") if node is not None and node.text is not None else ""
