"""The routes of Django projects: their URLconfs, the views they name and the routers of Django REST framework.

A URLconf is a module with ``urlpatterns``: ``path("checks/<uuid:code>/", views.details)``,
``re_path(r"^ping/(?P<code>[^/]+)/$", ...)``, ``include("hc.api.urls")`` (whose routes are under the prefix it is
matched by), a list of patterns or ``router.urls``. The project's ``ROOT_URLCONF`` is where they start; without one,
every URLconf nothing includes.

A view is a function (its methods those its decorators allow: ``require_POST``, ``api_view(["GET", "POST"])``), a class
(``ItemList.as_view()``: the methods of HTTP it defines, or those of the generic view of Django or DRF it derives from),
or a viewset - registered with a router (``router.register("items", ItemViewSet)``: ``items/`` for ``list`` and
``create``, ``items/{pk}/`` for ``retrieve``, ``update``, ``partial_update`` and ``destroy``, and the ``@action``s) or
given its actions (``ItemViewSet.as_view({"get": "list"})``). An action the code base writes is a handler like any
other; one the framework does is a route with the statement it runs on the view's model (``list``: ``SELECT``), its
fields those of the view's serializer (``ModelSerializer``: ``Meta.model``, ``fields``, ``read_only_fields``).
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final

from lineage_scanner.analysis.code.declarations import (
    Declarations,
    DeclaredClass,
    PythonModule,
    dotted,
    flag,
    keywords,
    last,
    string,
)
from lineage_scanner.analysis.code.modules import ModuleIndex, is_package, resolve_relative, statements
from lineage_scanner.analysis.code.payload_models import Find, payload_fields, returned_keys
from lineage_scanner.analysis.code.route import Route, Save
from lineage_scanner.domain.models import SchemaField, unique_fields
from lineage_scanner.schemas.orm.model import DeclaredModel

Fields = tuple[SchemaField, ...]

DJANGO_ROUTING_HINT: Final = (
    r"urlpatterns|rest_framework|django\.(?:views|http|shortcuts|urls|forms)|as_view"
    r"|from\s+django\s+import\s[^\n]*\bforms\b"
)
"""What a module that routes requests in Django, handles them or declares their forms mentions (every branch starts
with a literal)."""

_PATTERNS: Final = frozenset({"path", "re_path", "url"})
_HTTP: Final = ("get", "post", "put", "patch", "delete")
_ACTIONS: Final = {
    "list": ("GET", False, "SELECT"),
    "create": ("POST", False, "INSERT"),
    "retrieve": ("GET", True, "SELECT"),
    "update": ("PUT", True, "UPDATE"),
    "partial_update": ("PATCH", True, "UPDATE"),
    "destroy": ("DELETE", True, "DELETE"),
}
"""The actions a router routes: their method, whether they are of one row, and what they do to the model's table."""
_PROVIDED: Final = {
    "ModelViewSet": ("list", "create", "retrieve", "update", "partial_update", "destroy"),
    "ReadOnlyModelViewSet": ("list", "retrieve"),
    "ListModelMixin": ("list",),
    "CreateModelMixin": ("create",),
    "RetrieveModelMixin": ("retrieve",),
    "UpdateModelMixin": ("update", "partial_update"),
    "DestroyModelMixin": ("destroy",),
}
"""The classes of Django REST framework a viewset derives its actions from."""
_GENERIC: Final = {
    "ListAPIView": (("get", "SELECT"),),
    "RetrieveAPIView": (("get", "SELECT"),),
    "CreateAPIView": (("post", "INSERT"),),
    "DestroyAPIView": (("delete", "DELETE"),),
    "UpdateAPIView": (("put", "UPDATE"), ("patch", "UPDATE")),
    "ListCreateAPIView": (("get", "SELECT"), ("post", "INSERT")),
    "RetrieveUpdateAPIView": (("get", "SELECT"), ("put", "UPDATE"), ("patch", "UPDATE")),
    "RetrieveDestroyAPIView": (("get", "SELECT"), ("delete", "DELETE")),
    "RetrieveUpdateDestroyAPIView": (("get", "SELECT"), ("put", "UPDATE"), ("patch", "UPDATE"), ("delete", "DELETE")),
    "ListView": (("get", "SELECT"),),
    "DetailView": (("get", "SELECT"),),
    "CreateView": (("post", "INSERT"), ("put", "INSERT")),
    "UpdateView": (("get", "SELECT"), ("post", "UPDATE"), ("put", "UPDATE")),
    "DeleteView": (("get", "SELECT"), ("post", "DELETE"), ("delete", "DELETE")),
}
"""Generic views of Django and Django REST framework: the methods they handle and what they do to their model (as
Django 6.1 and DRF 3.18 define them; the empty form a ``CreateView`` renders is no data)."""
_METHODS: Final = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"})
_BODIES: Final = ("data", "POST", "json")
"""What holds the body of a request: Django REST framework's ``request.data``, Django's ``request.POST``, and
``request.json``, which code bases set with decorators of their own."""
_QUERIES: Final = ("GET", "query_params")
_PERFORMS: Final = frozenset({"self.perform_create", "self.perform_update"})
_VALIDATES: Final = frozenset({"model_validate", "model_validate_json", "parse_obj", "parse_raw"})
"""Pydantic's constructors of a model from data."""
_MAX_HANDED: Final = 3
"""How deep the functions a request is handed to are read."""
"""What saves the serializer a method of a view of Django REST framework hands it."""
_RESTRICTIONS: Final = {"require_POST": ("POST",), "require_GET": ("GET",), "require_safe": ("GET",)}
_CONVERTERS: Final = {"int": "integer", "uuid": "uuid", "slug": "string", "str": "string", "path": "string"}
_PATH_PARAMETER: Final = re.compile(r"<(?:(\w+):)?(\w+)>")
_REGEX_GROUP: Final = re.compile(r"\(\?P<(\w+)>(?:[^()]|\([^()]*\))*\)")
_API_TYPES: Final = (
    ("VARCHAR(", "varchar("), ("VARCHAR", "string"), ("TEXT", "string"), ("CITEXT", "string"), ("INET", "string"),
    ("SMALLINT", "integer"), ("BIGINT", "integer"), ("INTEGER", "integer"), ("NUMERIC", "decimal"),
    ("DOUBLE", "decimal"), ("BOOLEAN", "boolean"), ("TIMESTAMP", "timestamp"), ("DATE", "date"), ("TIME", "time"),
    ("INTERVAL", "duration"), ("UUID", "uuid"), ("BYTEA", "binary"), ("JSON", "object"), ("HSTORE", "object"),
)  # fmt: skip
"""Column types of Django's tables as types of the attributes of an API (``[]``: an array)."""
_SERIALIZER_TYPES: Final = {
    "CharField": "string", "EmailField": "string", "SlugField": "string", "URLField": "string", "RegexField": "string",
    "IPAddressField": "string", "ChoiceField": "string", "IntegerField": "integer", "FloatField": "decimal",
    "DecimalField": "decimal", "BooleanField": "boolean", "DateTimeField": "timestamp", "DateField": "date",
    "TimeField": "time", "DurationField": "duration", "UUIDField": "uuid", "JSONField": "object", "DictField": "object",
    "HStoreField": "object", "ListField": "array", "MultipleChoiceField": "array", "FileField": "string",
    "ImageField": "string",
}  # fmt: skip
_MAX_DEPTH: Final = 12


@dataclass(slots=True)
class _View:
    """A class of views as its bases in the code base and the framework make it."""

    declared: DeclaredClass
    methods: dict[str, DeclaredClass] = field(default_factory=dict)
    """Methods it has -> the class of the code base that defines them."""
    actions: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = field(default_factory=dict)
    """``@action`` methods."""
    frameworks: set[str] = field(default_factory=set)
    """The classes of Django and DRF it derives from (by their last name)."""
    attributes: dict[str, tuple[ast.expr, PythonModule]] = field(default_factory=dict)
    depths: dict[str, int] = field(default_factory=dict)
    """How far up the bases each attribute is declared (``0``: by the class itself)."""
    """Class attributes, the nearest first: ``queryset``, ``serializer_class``, ``lookup_field``, ..."""

    def attribute(self, name: str) -> tuple[ast.expr, PythonModule] | None:
        return self.attributes.get(name)


@dataclass(slots=True)
class _Held:
    """The names that hold a request in a function, and those that hold its body and its query."""

    requests: set[str]
    bodies: set[str] = field(default_factory=set)
    queries: set[str] = field(default_factory=set)

    @property
    def names(self) -> set[str]:
        return self.requests | self.bodies | self.queries

    def role(self, name: str, other: _Held) -> set[str]:
        """The names of ``other`` that hold what ``name`` holds here."""
        return other.requests if name in self.requests else other.bodies if name in self.bodies else other.queries


@dataclass(slots=True)
class _Payload:
    """What a function of a view exchanges, as :meth:`_Routes._payload` reads it."""

    sent: list[SchemaField] = field(default_factory=list)
    returned: list[SchemaField] = field(default_factory=list)
    query: list[SchemaField] = field(default_factory=list)
    """Query parameters."""
    saves: list[Save] = field(default_factory=list)


def django_routes(
    modules: Sequence[PythonModule],
    classes: Declarations[DeclaredClass],
    models: Declarations[DeclaredModel],
    index: ModuleIndex,
    root: str = "",
    payloads: Find | None = None,
) -> list[Route]:
    """The routes the URLconfs of ``modules`` declare: from ``root`` (``ROOT_URLCONF``), else every one not included
    (``payloads``: the Pydantic models of the code base, which views validate requests with)."""
    return _Routes(modules, classes, models, index, payloads).routes(root)


class _Routes:
    def __init__(
        self,
        modules: Sequence[PythonModule],
        classes: Declarations[DeclaredClass],
        models: Declarations[DeclaredModel],
        index: ModuleIndex,
        payloads: Find | None = None,
    ) -> None:
        self._modules = {module.name: module for module in modules}
        self._payloads = payloads
        self._read: dict[tuple[int, str, str], _Payload] = {}
        """What the methods of views are sent, return and save, by method and serializer: routes share methods."""
        self._walked: dict[int, list[ast.AST]] = {}  # the nodes of a function, by its id
        self._starred: dict[str, list[str]] = {}  # the modules a module imports every name of
        self._classes = classes
        self._models = models
        self._index = index
        self._views: dict[str, _View] = {}
        self._routers: dict[str, list[tuple[str, ast.expr, PythonModule]]] = {}
        """Qualified name of a router -> what is registered with it: prefix, viewset, the module that registers it."""
        for module in modules:
            if "Router" in module.source:
                self._read_routers(module)
        self._found: list[Route] = []

    # ------------------------------------------------------------------------------------------- URLconfs
    def routes(self, root: str) -> list[Route]:
        confs = [name for name, module in self._modules.items() if "urlpatterns" in module.source]
        included = {target for name in confs for target in self._includes(self._modules[name])}
        root = self._named(root, "")
        roots = [root] if root in self._modules else [name for name in confs if name not in included]
        for name in sorted(roots):
            module = self._modules.get(name)
            if module is not None:
                self._conf(self._variable(module, "urlpatterns"), module, "", {name})
        unique: dict[tuple[str, str, tuple[str, ...]], Route] = {}
        for route in self._found:
            unique.setdefault((route.function, route.path, route.methods), route)
        return list(unique.values())

    def _includes(self, module: PythonModule) -> Iterator[str]:
        for node in ast.walk(module.tree):
            if isinstance(node, ast.Call) and last(node.func) == "include" and node.args:
                target = node.args[0]
                text = self._named(string(target), module.name) or self._module_of(target, module)
                if text:
                    yield text

    def _named(self, name: str, importer: str) -> str:
        """The module a dotted name of Django's settings or ``include`` is: they are relative to the folder of
        ``manage.py`` (``include("dcim.urls")`` of ``netbox/dcim/urls.py``)."""
        if not name or name in self._modules:
            return name
        return self._index.resolve_module(name, importer or None) or name

    def _conf(self, patterns: Iterable[ast.expr], module: PythonModule, prefix: str, seen: set[str]) -> None:
        for pattern in patterns:
            if isinstance(pattern, ast.Starred):
                router = self._router_of(pattern.value, module)
                listed = f"{module.name}:{dotted(pattern.value)}"
                if router is not None:
                    self._router(router, prefix)
                elif listed not in seen and len(seen) < _MAX_DEPTH:
                    elements, owner = self._elements(pattern.value, module)
                    self._conf(elements, owner, prefix, seen | {listed})
                continue
            router = self._router_of(pattern, module)
            if router is not None:
                self._router(router, prefix)
                continue
            if not isinstance(pattern, ast.Call) or last(pattern.func) not in _PATTERNS or len(pattern.args) < 2:
                if isinstance(pattern, ast.Call) and last(pattern.func) == "i18n_patterns":
                    self._conf(pattern.args, module, prefix, seen)
                continue
            route = _route(pattern.args[0], module, regex=last(pattern.func) != "path")
            if route is None and _is_include(pattern.args[1]):
                route = ""  # path(settings.BASE_PATH, include(...)): where a deployment serves the site, "" by default
            if route is None:
                continue
            self._view(pattern.args[1], module, f"{prefix}{route}", seen)

    def _view(self, view: ast.expr, module: PythonModule, path: str, seen: set[str]) -> None:
        if isinstance(view, ast.Call) and last(view.func) == "include" and view.args:
            self._include(view.args[0], module, path, seen)
        elif isinstance(view, ast.Call) and isinstance(view.func, ast.Attribute) and view.func.attr == "as_view":
            found = self._class(view.func.value, module)
            if found is None:
                return
            mapping = view.args[0] if view.args and isinstance(view.args[0], ast.Dict) else None
            if mapping is not None:
                actions = {string(k).upper(): string(v) for k, v in zip(mapping.keys, mapping.values, strict=True) if k}
                self._actions(found, path, {m: a for m, a in actions.items() if m and a})
            else:
                self._class_view(found, path)
        elif isinstance(view, ast.Name | ast.Attribute) and not dotted(view).endswith(".urls"):  # admin.site.urls
            self._function(view, module, path)

    def _include(self, target: ast.expr, module: PythonModule, prefix: str, seen: set[str]) -> None:
        if isinstance(target, ast.Tuple) and target.elts:
            self._include(target.elts[0], module, prefix, seen)
            return
        router = self._router_of(target, module)
        if router is not None:
            self._router(router, prefix)
            return
        if isinstance(target, ast.List):
            self._conf(target.elts, module, prefix, seen)
            return
        name = self._named(string(target), module.name) or self._module_of(target, module)
        included = self._modules.get(name)
        if included is not None and name not in seen and len(seen) < _MAX_DEPTH:
            self._conf(self._variable(included, "urlpatterns"), included, prefix, seen | {name})
        elif included is None and isinstance(target, ast.Name):  # a list of patterns of this module
            self._conf(self._variable(module, target.id), module, prefix, seen)

    def _module_of(self, node: ast.expr, module: PythonModule) -> str:
        """The URLconf a name of a module stands for (``from app import urls as app_urls``; ``""``: none)."""
        if not isinstance(node, ast.Name | ast.Attribute):
            return ""
        qualified = module.qualified(node)
        return qualified if qualified in self._modules else ""

    def _elements(self, node: ast.expr, module: PythonModule) -> tuple[list[ast.expr], PythonModule]:
        """The patterns a name of a list stands for (``*issue_urls``, of this module or another), and their module."""
        if isinstance(node, ast.List | ast.Tuple):
            return list(node.elts), module
        qualified = _global(module, node)
        owner, _, name = qualified.rpartition(".")
        other = self._modules.get(owner)
        if other is not None:
            return self._variable(other, name), other
        return (self._variable(module, dotted(node)) if isinstance(node, ast.Name) else []), module

    @staticmethod
    def _variable(module: PythonModule, name: str) -> list[ast.expr]:
        """The elements of the list a module builds in ``name``: assigned, added to, extended, appended."""
        found: list[ast.expr] = []
        for statement in statements(module.tree.body):
            value: ast.expr | None = None
            if isinstance(statement, ast.Assign) and any(_named(t, name) for t in statement.targets):
                before, found = found, []
                for item in _items(statement.value):  # urlpatterns = urlpatterns + [...]
                    own = isinstance(item, ast.Starred) and _named(item.value, name)
                    found.extend(before if own else [item])
                continue
            if isinstance(statement, ast.AnnAssign | ast.AugAssign) and _named(statement.target, name):
                value = statement.value
            elif isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Call):
                call = statement.value
                if isinstance(call.func, ast.Attribute) and _named(call.func.value, name):
                    if call.func.attr == "append" and call.args:
                        found.append(call.args[0])
                    elif call.func.attr in ("extend", "insert") and call.args:
                        value = call.args[-1]
            found.extend(_items(value))
        return found

    # ---------------------------------------------------------------------------------------------- views
    def _function(self, node: ast.expr, module: PythonModule, path: str) -> None:
        qualified = self._index.resolve_callee(_global(module, node), module.name) or _global(module, node)
        owner, _, name = qualified.rpartition(".")
        defined = self._modules.get(owner)
        function = _function_named(defined, name) if defined is not None else None
        methods = _methods(function) if function is not None else ("GET",)
        parameters = _parameters(path)
        payload = self._payload(function, defined) if function is not None and defined is not None else _Payload()
        parameters = unique_fields((*parameters, *payload.query))
        response = unique_fields(payload.returned) or (returned_keys(function) if function is not None else ())
        inputs = ("request", *(f.name for f in parameters))
        self._found.append(Route(
            owner, qualified, methods, _normal(path), inputs, parameters, unique_fields(payload.sent), response,
            _summary(function), saves=tuple(payload.saves),
        ))  # fmt: skip

    def _class_view(self, view: _View, path: str) -> None:
        handled: set[str] = {method for method in _HTTP if method in view.methods}
        for method in sorted(handled):
            self._handler(view, method, (method.upper(),), path)
        generic: dict[str, tuple[str, list[str]]] = {}
        for base in sorted(view.frameworks):
            for method, statement in _GENERIC.get(base, ()):
                if method not in handled:
                    handled.add(method)
                    generic.setdefault(statement, (method, []))[1].append(method.upper())
        for statement, (method, methods) in generic.items():
            self._generic(view, method, tuple(methods), path, statement)

    def _actions(self, view: _View, path: str, actions: Mapping[str, str]) -> None:
        """``as_view({"get": "list"})`` and the routes of a router: what handles each method of ``path`` (the actions
        of the framework that run one statement - ``update`` and ``partial_update`` - are one handler of it)."""
        generic: dict[str, tuple[str, list[str]]] = {}
        for method, action in actions.items():
            if action in view.methods or action in view.actions:
                self._handler(view, action, (method,), path)
            elif action in _ACTIONS and self._provides(view, action):
                generic.setdefault(_ACTIONS[action][2], (action, []))[1].append(method)
        for statement, (action, methods) in generic.items():
            self._generic(view, action, tuple(methods), path, statement)

    def _handler(self, view: _View, method: str, methods: tuple[str, ...], path: str) -> None:
        """A method of a view the code base writes: what it is sent and returns, as far as its serializer says."""
        definer = view.methods.get(method, view.declared)
        function = _function_named_in(definer.node, method)
        model = self._model_of(view)
        parameters = _parameters(path, model)
        writes = method in ("post", "put", "patch", "create", "update", "partial_update")
        serializes = function is not None and _serializes(self._nodes(function), self._serializer(view))
        response, request = self._serialized(view, write=writes) if serializes else ((), ())
        payload = self._payload(function, definer.module, self._serializer(view)) if function else _Payload()
        statement = ""
        if function and model and self._provides(view, method) and _delegates(self._nodes(function), method):
            statement = _ACTIONS[method][2]  # it does what the framework does, and something around it
            response, request = self._serialized(view, write=statement in ("INSERT", "UPDATE"), model=model)
            response = () if statement == "DELETE" else response
        request = unique_fields((*request, *payload.sent))
        response = response or unique_fields(payload.returned) or (returned_keys(function) if function else ())
        parameters = unique_fields((*parameters, *payload.query))
        self._found.append(Route(
            definer.module.name, f"{definer.name}.{method}", methods, _normal(path),
            ("request", *(f.name for f in parameters)), parameters, request, response, _summary(function),
            model.name if model is not None else "", statement, saves=tuple(payload.saves),
        ))  # fmt: skip

    def _generic(self, view: _View, action: str, methods: tuple[str, ...], path: str, statement: str) -> None:
        model = self._model_of(view)
        if model is None:
            return
        parameters = _parameters(path, model)
        writes = statement in ("INSERT", "UPDATE")
        response, request = self._serialized(view, write=writes, model=model)
        if self._serializer(view) is None:  # a generic view of Django: it renders what it reads, redirects once written
            fields = self._form_fields(view, model) or _model_fields(model, view)
            response, request = (fields, ()) if statement == "SELECT" else ((), fields)
        if statement == "DELETE":
            response = ()
        self._found.append(Route(
            view.declared.module.name, f"{view.declared.name}.{action}", methods, _normal(path),
            ("request", *(f.name for f in parameters)), parameters, request if writes else (), response,
            _summary(view.declared.node), model.name, statement, view.declared.node.lineno,
        ))  # fmt: skip

    def _payload(
        self,
        function: ast.FunctionDef | ast.AsyncFunctionDef,
        module: PythonModule,
        own: tuple[_View, DeclaredModel | None] | None = None,
        held: _Held | None = None,
        depth: int = 0,
    ) -> _Payload:
        """What a view's function is sent - the fields of the forms and serializers it fills from the request, the
        keys it reads of the body (``request.POST["name"]``, ``request.data.get("name")``) -, the fields of the
        serializers whose data it returns, the query parameters it reads (``request.GET.get("q")``) and the rows it
        saves through forms and serializers of models (``own``: the serializer of the view, ``self.get_serializer``).
        So do the functions of the code base it hands the request or its body to (``held``: the names that hold them
        there), and what one of them returns is what the view returns where the view returns it."""
        if held is None:  # a view's own method, which several routes may share
            key = (id(function), own[0].declared.name if own else "", own[1].name if own and own[1] else "")
            if key not in self._read:
                given = [
                    a.arg for a in (*function.args.posonlyargs, *function.args.args) if a.arg not in ("self", "cls")
                ]
                self._read[key] = self._payload(function, module, own, _Held({*given[:1], "self.request"}), depth)
            return self._read[key]
        nodes = self._nodes(function)
        requests = held.requests
        bodies = {*held.bodies, *(f"{r}.{part}" for r in requests for part in _BODIES)}
        queries = {*held.queries, *(f"{r}.{part}" for r in requests for part in _QUERIES)}
        bound: dict[int, str] = {}  # a call -> the name it is assigned to
        for node in nodes:  # data = request.data
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                value = dotted(node.value)
                (bodies if value in bodies else queries if value in queries else set()).add(node.targets[0].id)
                if isinstance(node.value, ast.Call):
                    bound[id(node.value)] = node.targets[0].id
        saved: set[int | str] = set()  # what is saved: serializer.save(), self.perform_create(serializer)
        for node in nodes:
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "save":
                saved.add(id(node.func.value) if isinstance(node.func.value, ast.Call) else dotted(node.func.value))
            elif isinstance(node, ast.Call) and dotted(node.func) in _PERFORMS and node.args:
                saved.add(dotted(node.args[0]))
        found = _Payload()
        answers = any(_returns_data(node) for node in nodes if isinstance(node, ast.Return))
        for node in nodes:
            read = _key_of(node, bodies | queries)
            if read is not None:
                (found.sent if read[0] in bodies else found.query).append(SchemaField(read[1]))
            validated = _validated(node, bodies) if self._payloads is not None else None
            if validated is not None and self._payloads is not None:  # Spec.model_validate(request.json)
                found.sent.extend(payload_fields(validated, module.name, module.aliases, self._payloads))
            filled = self._filled(node, module) if isinstance(node, ast.Call) else None
            if own is not None and isinstance(node, ast.Call) and dotted(node.func) == "self.get_serializer":
                filled = own
            if filled is None or not isinstance(node, ast.Call):
                continue
            view, model = filled
            serializer = _is_serializer(view) or filled is own
            given_keywords = keywords(node)
            data = given_keywords.get("data") or (node.args[0] if node.args and not serializer else None)
            source = dotted(data.values[0] if isinstance(data, ast.BoolOp) else data) if data is not None else ""
            response, request = _serializer_fields(view, model, write=True)
            if source in bodies:
                found.sent.extend(request)
                if model is not None and (id(node) in saved or bound.get(id(node), "\0") in saved):
                    row = "instance" in given_keywords or (serializer and bool(node.args))
                    found.saves.append(Save(model.name, "UPDATE" if row else "INSERT", request, node.lineno))
            elif source in queries:
                found.query.extend(SchemaField(f.name, f.data_type) for f in request)
            if answers and serializer:
                found.returned.extend(response)
        if depth < _MAX_HANDED:
            self._handed(function, nodes, module, own, _Held(requests, bodies, queries), depth, found)
        return found

    def _handed(
        self,
        function: ast.FunctionDef | ast.AsyncFunctionDef,
        nodes: list[ast.AST],
        module: PythonModule,
        own: tuple[_View, DeclaredModel | None] | None,
        held: _Held,
        depth: int,
        found: _Payload,
    ) -> None:
        """What the functions of the code base ``function`` hands the request or its body to are sent and save, and
        what those it returns return (``return create_check(request)``)."""
        returned = {id(n.value) for n in nodes if isinstance(n, ast.Return) and n.value is not None}
        for node in nodes:
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
                continue
            passed = [(i, a) for i, a in enumerate(node.args)] + [(k.arg, k.value) for k in node.keywords if k.arg]
            if not any(dotted(value) in held.names for _, value in passed):
                continue
            qualified = self._index.resolve_callee(_global(module, node.func), module.name) or _global(
                module, node.func
            )
            owner, _, name = qualified.rpartition(".")
            defined = self._modules.get(owner)
            callee = _function_named(defined, name) if defined is not None else None
            if callee is None or defined is None or callee is function:
                continue
            parameters = [a.arg for a in (*callee.args.posonlyargs, *callee.args.args)]
            given = _Held(set(), set(), set())
            for where, value in passed:
                parameter = parameters[where] if isinstance(where, int) and where < len(parameters) else where
                text = dotted(value)
                if isinstance(parameter, str) and text in held.names:
                    held.role(text, given).add(parameter)
            handed = self._payload(callee, defined, own, given, depth + 1)
            found.sent.extend(handed.sent)
            found.query.extend(handed.query)
            found.saves.extend(handed.saves)
            if id(node) in returned:
                found.returned.extend(handed.returned or returned_keys(callee))

    def _nodes(self, function: ast.FunctionDef | ast.AsyncFunctionDef) -> list[ast.AST]:
        """The nodes of a function: views and the functions they hand the request to are read by several routes."""
        if id(function) not in self._walked:
            self._walked[id(function)] = list(ast.walk(function))
        return self._walked[id(function)]

    def _filled(self, call: ast.Call, module: PythonModule) -> tuple[_View, DeclaredModel | None] | None:
        """The form or serializer of the code base a call makes, and its ``Meta.model``."""
        found = self._class(call.func, module)
        if found is None or not (_is_serializer(found) or any(b.endswith("Form") for b in found.frameworks)):
            return None
        meta = _meta(found.declared)
        return found, self._model_in(meta["model"], found.declared.module) if "model" in meta else None

    def _form_fields(self, view: _View, model: DeclaredModel) -> Fields:
        """The fields of the ``form_class`` of a generic view of Django, which it takes over ``fields`` (Django 6.1's
        ``ModelFormMixin.get_form_class``)."""
        found = view.attribute("form_class")
        form = self._class(*found) if found is not None else None
        if form is None or not any(b.endswith("Form") for b in form.frameworks):
            return ()
        meta = _meta(form.declared)
        own = self._model_in(meta["model"], form.declared.module) if "model" in meta else None
        return _serializer_fields(form, own or model, write=True)[1]

    def _provides(self, view: _View, action: str) -> bool:
        return any(action in _PROVIDED.get(base, ()) for base in view.frameworks)

    # -------------------------------------------------------------------------------------------- routers
    def _read_routers(self, module: PythonModule) -> None:
        for statement in statements(module.tree.body):
            if isinstance(statement, ast.Assign) and isinstance(statement.value, ast.Call):
                if last(statement.value.func).endswith("Router"):  # a router's URLs end with / or not: one endpoint
                    for target in statement.targets:
                        if isinstance(target, ast.Name):
                            self._routers[f"{module.name}.{target.id}"] = []
            elif isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Call):
                call = statement.value
                if isinstance(call.func, ast.Attribute) and call.func.attr == "register" and len(call.args) >= 2:
                    router = self._routers.get(_global(module, call.func.value))
                    prefix = string(call.args[0])
                    if router is not None and prefix:
                        router.append((prefix, call.args[1], module))

    def _router_of(self, node: ast.expr, module: PythonModule) -> str | None:
        """The router whose URLs ``node`` is (``router.urls``)."""
        if isinstance(node, ast.Attribute) and node.attr == "urls":
            name = _global(module, node.value)
            return name if name in self._routers else None
        return None

    def _router(self, name: str, prefix: str) -> None:
        for registered, viewset, module in self._routers[name]:
            view = self._class(viewset, module)
            if view is None:
                continue
            base = f"{prefix}{registered.strip('/')}/"
            lookup = self._lookup(view)
            listed = {a: m for a, (m, detail, _) in _ACTIONS.items() if not detail}
            detailed = {a: m for a, (m, detail, _) in _ACTIONS.items() if detail}
            self._actions(view, base, {m: a for a, m in listed.items() if self._has(view, a)})
            detail_path = f"{base}{{{lookup}}}/"
            self._actions(view, detail_path, {m: a for a, m in detailed.items() if self._has(view, a)})
            for action, function in view.actions.items():
                detail, url_path, methods = _action(function)
                path = f"{detail_path if detail else base}{url_path or action}/"
                self._actions(view, path, dict.fromkeys(methods, action))

    def _has(self, view: _View, action: str) -> bool:
        return action in view.methods or self._provides(view, action)

    def _lookup(self, view: _View) -> str:
        for name in ("lookup_url_kwarg", "lookup_field"):
            found = view.attribute(name)
            if found is not None and string(found[0]):
                return string(found[0])
        return "pk"

    # ------------------------------------------------------------------------------------ classes, models
    def _class(self, node: ast.expr, module: PythonModule) -> _View | None:
        declared = self._classes.find(module.qualified(node), module.name)
        if declared is None:
            return None
        if declared.name not in self._views:
            view = _View(declared)
            self._walk(view, declared, 0, set())
            self._views[declared.name] = view
        return self._views[declared.name]

    def _walk(self, view: _View, declared: DeclaredClass, depth: int, seen: set[str]) -> None:
        if declared.name in seen or depth > _MAX_DEPTH:
            return
        seen.add(declared.name)
        for statement in declared.node.body:
            if isinstance(statement, ast.FunctionDef | ast.AsyncFunctionDef):
                if any(last(d.func if isinstance(d, ast.Call) else d) == "action" for d in statement.decorator_list):
                    view.actions.setdefault(statement.name, statement)
                view.methods.setdefault(statement.name, declared)
            elif isinstance(statement, ast.Assign):
                for target in statement.targets:
                    if isinstance(target, ast.Name):
                        view.attributes.setdefault(target.id, (statement.value, declared.module))
                        view.depths.setdefault(target.id, depth)
        for base in declared.bases:
            parent = self._classes.find(base, declared.module.name)
            if parent is not None:
                self._walk(view, parent, depth + 1, seen)
            else:
                view.frameworks.add(base.rpartition(".")[2])

    def _model_of(self, view: _View) -> DeclaredModel | None:
        """The model a view's queryset, ``model`` or serializer names."""
        for name in ("model", "queryset"):
            found = view.attribute(name)
            if found is not None:
                model = self._model_in(*found)
                if model is not None:
                    return model
        definer = view.methods.get("get_queryset")
        function = _function_named_in(definer.node, "get_queryset") if definer is not None else None
        if definer is not None and function is not None:
            model = self._model_in(function, definer.module)
            if model is not None:
                return model
        serializer = self._serializer(view)
        return serializer[1] if serializer is not None else None

    def _model_in(self, node: ast.AST, module: PythonModule) -> DeclaredModel | None:
        """The first model ``node`` names: ``Check``, ``Check.objects.filter(...)``, ``Site`` of ``from dcim.models
        import *``."""
        for found in ast.walk(node):
            if isinstance(found, ast.Name | ast.Attribute):
                model = self._models.find(module.qualified(found), module.name)
                if model is None and isinstance(found, ast.Name) and found.id not in module.aliases:
                    if module.name not in self._starred:
                        self._starred[module.name] = list(_stars(module))
                    starred = (
                        self._models.find(f"{star}.{found.id}", module.name) for star in self._starred[module.name]
                    )
                    model = next((m for m in starred if m is not None), None)
                if model is not None:
                    return model
        return None

    def _serializer(self, view: _View) -> tuple[_View, DeclaredModel | None] | None:
        found = view.attribute("serializer_class")
        serializer = self._class(*found) if found is not None else None
        if serializer is None:
            return None
        meta = _meta(serializer.declared)
        model = self._model_in(meta["model"], serializer.declared.module) if "model" in meta else None
        return serializer, model

    def _serialized(self, view: _View, *, write: bool, model: DeclaredModel | None = None) -> tuple[Fields, Fields]:
        """What a view's serializer returns, and what it is sent (``write``)."""
        serializer = self._serializer(view)
        if serializer is None:
            return (), ()
        found, own = serializer
        return _serializer_fields(found, own or model, write=write)


# ------------------------------------------------------------------------------------------------ helpers
def _named(node: ast.expr, name: str) -> bool:
    return isinstance(node, ast.Name) and node.id == name


def _items(value: ast.expr | None) -> list[ast.expr]:
    """The patterns of a list expression: ``[...]``, ``[...] + router.urls``, ``router.urls``."""
    if value is None:
        return []
    if isinstance(value, ast.List | ast.Tuple):
        return list(value.elts)
    if isinstance(value, ast.BinOp):
        return [*_items(value.left), *_items(value.right)]
    return [ast.Starred(value=value, ctx=ast.Load())] if isinstance(value, ast.Name | ast.Attribute) else []


def _global(module: PythonModule, node: ast.expr) -> str:
    """The qualified name of ``node``: through the imports of ``module``, else a name of ``module``."""
    text = dotted(node)
    head = text.partition(".")[0]
    return module.qualified(node) if head in module.aliases else f"{module.name}.{text}"


def _delegates(nodes: Iterable[ast.AST], action: str) -> bool:
    """Whether a method of a view (its nodes) runs the action of its framework it overrides (``super().list(...)``)."""
    return any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == action
        and isinstance(node.func.value, ast.Call)
        and last(node.func.value.func) == "super"
        for node in nodes
    )


def _stars(module: PythonModule) -> Iterator[str]:
    """The modules ``module`` imports every name of (``from dcim.models import *``)."""
    for statement in statements(module.tree.body):
        if isinstance(statement, ast.ImportFrom) and any(alias.name == "*" for alias in statement.names):
            if not statement.level:
                yield statement.module or ""
            elif name := resolve_relative(
                module.name, statement.level, statement.module, is_package=is_package(module.path)
            ):
                yield name


def _is_include(view: ast.expr) -> bool:
    return isinstance(view, ast.Call) and last(view.func) == "include"


def _route(node: ast.expr, module: PythonModule, *, regex: bool) -> str | None:
    """The route of a pattern as a path: ``<int:pk>`` and ``(?P<pk>[0-9]+)`` are ``{pk}``-like parts."""
    text = _text(node, module)
    if text is None:
        return None
    if not regex:
        return text
    text = _REGEX_GROUP.sub(lambda m: "<" + m.group(1) + ">", text.removeprefix("^").removesuffix("$"))
    return text.removesuffix(r"\Z").replace("/?", "/").replace("\\", "")


def _text(node: ast.expr, module: PythonModule) -> str | None:
    """A string a pattern is given: a constant, or one of the module's (``f"{prefix}admin/"``, ``prefix = ""``; a
    part only runtime knows is ``""``, as settings leave it by default)."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else None
    if isinstance(node, ast.Name):
        value = next((s.value for s in module.tree.body if isinstance(s, ast.Assign) and any(
            _named(t, node.id) for t in s.targets)), None)  # fmt: skip
        return _text(value, module) if isinstance(value, ast.Constant | ast.JoinedStr) else None
    if isinstance(node, ast.JoinedStr):
        parts = [
            _text(v, module) if isinstance(v, ast.Constant) else _text(v.value, module) or ""
            for v in node.values
            if isinstance(v, ast.Constant | ast.FormattedValue)
        ]
        return "".join(part or "" for part in parts)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _text(node.left, module), _text(node.right, module)
        return left + right if left is not None and right is not None else None
    return None


def _normal(path: str) -> str:
    """``/checks/{code}``: the endpoint as other routes are named (``<uuid:code>`` is ``{code}``)."""
    named = _PATH_PARAMETER.sub(lambda m: "{" + m.group(2) + "}", path)
    return "/" + re.sub(r"/{2,}", "/", named).strip("/")


def _parameters(path: str, model: DeclaredModel | None = None) -> Fields:
    """The parameters of a path, typed by their converters (a router's lookup: as the model's key)."""
    found: list[SchemaField] = []
    for converter, name in _PATH_PARAMETER.findall(path):
        found.append(SchemaField(name, _CONVERTERS.get(converter, "string")))
    for name in re.findall(r"\{(\w+)\}", path):
        column = model.columns.get(name) if model is not None else None
        if column is None and model is not None and name == "pk":
            column = next((c for c in model.columns.values() if c.primary_key), None)
        found.append(SchemaField(name, _api_type(column.data_type) if column is not None else ""))
    return unique_fields(found)


def _function_named(module: PythonModule, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
    return _function_named_in(module.tree, name)


def _function_named_in(node: ast.AST, name: str) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
    body = getattr(node, "body", [])
    return next((n for n in body if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef) and n.name == name), None)


def _methods(function: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[str, ...]:
    """The methods a function view handles: as its decorators restrict them, or as its body tells them apart."""
    for decorator in function.decorator_list:
        name = last(decorator.func if isinstance(decorator, ast.Call) else decorator)
        if name in _RESTRICTIONS:
            return _RESTRICTIONS[name]
        named = _named_methods(decorator) if isinstance(decorator, ast.Call) else ()
        if named:  # require_http_methods(["GET", "POST"]), api_view(["POST"]), a project's own: cors("POST")
            return named
    compared: dict[str, None] = {"GET": None}
    for node in ast.walk(function):
        if isinstance(node, ast.Compare) and dotted(node.left).endswith(".method"):
            for other in node.comparators:
                values = other.elts if isinstance(other, ast.List | ast.Tuple | ast.Set) else [other]
                compared.update(dict.fromkeys(string(v).upper() for v in values if string(v)))
        elif isinstance(node, ast.Attribute) and node.attr in ("POST", "FILES") and dotted(node.value) == "request":
            compared["POST"] = None
    return tuple(compared)


def _named_methods(call: ast.Call) -> tuple[str, ...]:
    """The methods of HTTP a decorator is given, if it is given nothing else (``OPTIONS`` and ``HEAD`` aside)."""
    given = call.args[0].elts if len(call.args) == 1 and isinstance(call.args[0], ast.List | ast.Tuple) else call.args
    names = [string(node).upper() for node in given]
    if not names or not all(name in _METHODS for name in names):
        return ()
    return tuple(dict.fromkeys(name for name in names if name not in ("OPTIONS", "HEAD")))


def _action(function: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[bool, str, tuple[str, ...]]:
    """``@action(detail=True, methods=["post"], url_path="pause")``: of a row, its path, its methods."""
    for decorator in function.decorator_list:
        if isinstance(decorator, ast.Call) and last(decorator.func) == "action":
            given = keywords(decorator)
            listed = given.get("methods")
            values = listed.elts if isinstance(listed, ast.List | ast.Tuple) else []
            methods = tuple(string(v).upper() for v in values if string(v)) or ("GET",)
            return flag(given.get("detail")) is True, string(given.get("url_path")), methods
    return False, "", ("GET",)


def _summary(node: ast.AST | None) -> str:
    if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return ""
    text = (ast.get_docstring(node) or "").strip().split("\n\n", 1)[0]
    return " ".join(text.split())


def _serializes(nodes: Iterable[ast.AST], serializer: tuple[_View, object] | None) -> bool:
    """Whether a method of a view (its nodes) serializes: ``self.get_serializer(...)``, its serializer's class."""
    named = serializer[0].declared.node.name if serializer is not None else ""
    for node in nodes:
        if isinstance(node, ast.Attribute) and node.attr in ("get_serializer", "serializer_class"):
            return True
        if isinstance(node, ast.Name) and named and node.id == named:
            return True
    return False


def _is_serializer(view: _View) -> bool:
    return any(base.endswith("Serializer") for base in view.frameworks)


def _validated(node: ast.AST, bodies: set[str]) -> ast.expr | None:
    """The model a body is validated with: ``Spec.model_validate(request.json)``, ``Spec(**request.data)``."""
    if not isinstance(node, ast.Call):
        return None
    if isinstance(node.func, ast.Attribute) and node.func.attr in _VALIDATES and node.args:
        return node.func.value if dotted(node.args[0]) in bodies else None
    unpacked = any(k.arg is None and dotted(k.value) in bodies for k in node.keywords)
    return node.func if unpacked and isinstance(node.func, ast.Name | ast.Attribute) else None


def _key_of(node: ast.AST, holders: set[str]) -> tuple[str, str] | None:
    """``(holder, key)`` of ``holder["key"]``, ``holder.get("key")`` and ``holder.getlist("key")``."""
    if isinstance(node, ast.Subscript) and dotted(node.value) in holders and string(node.slice):
        return dotted(node.value), string(node.slice)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in ("get", "getlist"):
        holder = dotted(node.func.value)
        if holder in holders and node.args and string(node.args[0]):
            return holder, string(node.args[0])
    return None


def _returns_data(node: ast.Return) -> bool:
    """A return of what a serializer made (``Response(serializer.data)``)."""
    return node.value is not None and any(
        isinstance(n, ast.Attribute) and n.attr == "data" and not dotted(n.value).endswith("request")
        for n in ast.walk(node.value)
    )


def _meta(declared: DeclaredClass) -> dict[str, ast.expr]:
    meta = next((n for n in declared.node.body if isinstance(n, ast.ClassDef) and n.name == "Meta"), None)
    found: dict[str, ast.expr] = {}
    for statement in meta.body if meta is not None else ():
        if isinstance(statement, ast.Assign):
            for target in statement.targets:
                if isinstance(target, ast.Name):
                    found[target.id] = statement.value
    return found


def _strings(node: ast.expr | None) -> list[str]:
    if isinstance(node, ast.List | ast.Tuple | ast.Set):
        return [text for element in node.elts if (text := string(element))]
    return []


def _serializer_fields(serializer: _View, model: DeclaredModel | None, *, write: bool) -> tuple[Fields, Fields]:
    """The fields a serializer returns, and those it is sent: declared ones and those of ``Meta.model``."""
    meta = _meta(serializer.declared)
    declared: dict[str, tuple[str, bool, bool]] = {}  # name -> type, read only, write only
    ordered = sorted(serializer.attributes.items(), key=lambda item: -serializer.depths.get(item[0], 0))
    for name, (value, _) in ordered:  # as Django and DRF order them: the fields of the bases first
        if isinstance(value, ast.Call) and name != "Meta" and not name.startswith("_"):
            callee = last(value.func)
            if callee.endswith(("Field", "Serializer")) or callee in ("SerializerMethodField",):
                given = keywords(value)
                readable = flag(given.get("read_only")) is True or callee in ("SerializerMethodField", "ReadOnlyField")
                nested = "object" if callee.endswith("Serializer") else ""
                kind = "array" if flag(given.get("many")) is True else _SERIALIZER_TYPES.get(callee, nested)
                declared[name] = (kind, readable, flag(given.get("write_only")) is True)
    columns = model.columns if model is not None else {}
    listed = meta.get("fields")
    names = _strings(listed)
    if model is not None and (string(listed) == "__all__" or listed is None):
        names = _all_fields(model, list(declared), serializer=_is_serializer(serializer))
    elif listed is None:
        names = list(declared)
    excluded = set(_strings(meta.get("exclude")))
    read_only = set(_strings(meta.get("read_only_fields")))
    extra = meta.get("extra_kwargs")
    write_only: set[str] = set()
    if isinstance(extra, ast.Dict):
        for key, value in zip(extra.keys, extra.values, strict=True):
            options = {string(k): v for k, v in zip(value.keys, value.values, strict=True)} if isinstance(
                value, ast.Dict) else {}  # fmt: skip
            if key is not None and flag(options.get("write_only")) is True:
                write_only.add(string(key))
            if key is not None and flag(options.get("read_only")) is True:
                read_only.add(string(key))
    response: list[SchemaField] = []
    request: list[SchemaField] = []
    for name in names:
        if name in excluded:
            continue
        column = columns.get(name)
        if name in declared:
            kind, only_read, only_write = declared[name]
            item = SchemaField(name, kind)
        elif column is not None:
            only_read, only_write = column.primary_key, False
            item = SchemaField(name, _api_type(column.data_type), column.nullable, False, column.description)
        else:
            only_read, only_write = False, False
            item = SchemaField(name)
        if not (only_write or name in write_only):
            response.append(item)
        if write and not (only_read or name in read_only):
            request.append(item)
    return unique_fields(response), unique_fields(request)


def _all_fields(model: DeclaredModel, declared: list[str], *, serializer: bool) -> list[str]:
    """The fields of ``__all__``: for Django REST framework the key, the declared fields, the model's other fields,
    then its foreign keys; for a form of Django the model's fields in their order, then the declared ones."""
    columns = model.columns
    named = [a for a in columns if not (a.endswith("_id") and a.removesuffix("_id") in columns)]
    if not serializer:
        return [*named, *(n for n in declared if n not in named)]
    keys = [a for a in named if columns[a].primary_key]
    related = {r.attribute for r in model.relations if r.own and not r.many}
    plain = [a for a in named if a not in keys and a not in related and a not in declared]
    return list(dict.fromkeys([*keys, *declared, *plain, *(a for a in named if a in related)]))


def _model_fields(model: DeclaredModel, view: _View) -> Fields:
    """The fields of a generic view of Django: those it names (``fields = [...]``), else its model's columns."""
    named = view.attribute("fields")
    names = _strings(named[0]) if named is not None else []
    columns = model.columns
    chosen = names or [a for a, c in columns.items() if not (a.endswith("_id") and a.removesuffix("_id") in columns)]
    return tuple(
        SchemaField(name, _api_type(columns[name].data_type), columns[name].nullable) if name in columns else
        SchemaField(name)
        for name in chosen
    )  # fmt: skip


def _api_type(data_type: str) -> str:
    """A column type of Django's tables as a type of an attribute of an API."""
    if data_type.endswith("[]"):
        return "array"
    for prefix, kind in _API_TYPES:
        if data_type.startswith(prefix):
            return data_type.lower() if kind == "varchar(" else kind
    return ""
