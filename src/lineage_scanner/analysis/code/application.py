"""What a web application declares: the tables of its ORM models and the routes of its API.

Both span modules - a model is imported from ``app.models``, a router is mounted under a prefix by another
module -, so they are collected from the whole repository before extraction, as facts a file may consult:

* :class:`OrmModel` - the table of a SQLAlchemy or SQLModel class and the column behind each of its attributes,
* :class:`Route` - an endpoint a function handles (FastAPI and Starlette routers, Flask and its blueprints): its
  HTTP methods, its full path (the prefixes of the routers it is mounted under, then its own), the
  parameters that carry the request, not a dependency (``Depends(get_db)``, a session), and the fields of what it is
  sent and of what it returns (:mod:`lineage_scanner.analysis.code.payload_models`).

Python is read with :mod:`ast`, so nothing is imported or run. The routes of Express applications (JavaScript,
TypeScript) are read by :mod:`lineage_scanner.analysis.code.express_routes`.
"""

from __future__ import annotations

import ast
import hashlib
import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from dataclasses import field as member
from typing import Final, Protocol

from lineage_scanner.analysis.code.declarations import (
    Declarations,
    PythonModule,
    class_declarations,
    dotted,
    keywords,
)
from lineage_scanner.analysis.code.dependencies import Answer, returned_rows
from lineage_scanner.analysis.code.django_routes import DJANGO_ROUTING_HINT, django_routes
from lineage_scanner.analysis.code.express_routes import express_routes
from lineage_scanner.analysis.code.modules import ModuleIndex, is_package
from lineage_scanner.analysis.code.payload_models import (
    Find,
    annotated_field,
    payload_classes,
    payload_fields,
    returned_keys,
)
from lineage_scanner.analysis.code.route import Route
from lineage_scanner.domain.models import SchemaField, unique_fields
from lineage_scanner.schemas.orm import (
    DJANGO_HINT,
    DeclaredModel,
    DjangoSettings,
    Framework,
    Relation,
    orm_models,
    orm_modules,
)

_HINT: Final = re.compile(
    r"__tablename__|APIRouter|FastAPI|Blueprint|Flask\s*\(|include_router|register_blueprint|pydantic|BaseModel"
    r"|sqlmodel|SQLModel|Column\s*\(|mapped_column|Mapped\[|Depends\b|" + DJANGO_HINT + "|" + DJANGO_ROUTING_HINT
)
_ROUTERS: Final = frozenset({"FastAPI", "APIRouter", "Flask", "Blueprint"})
_ROUTING: Final = re.compile(r"(?:FastAPI|APIRouter|Flask|Blueprint)\b|include_router|register_blueprint")
_MOUNTS: Final = frozenset({"include_router", "register_blueprint"})
_METHODS: Final = frozenset({"get", "post", "put", "patch", "delete", "head"})
_ANY_METHOD: Final = frozenset({"route", "api_route"})
_CONVERTER: Final = re.compile(r"\{(\w+):\w+\}|<(?:\w+:)?(\w+)>")
_DEPENDENCIES: Final = re.compile(
    r"\b(?:Depends|Security|Session|AsyncSession|Request|Response|BackgroundTasks|WebSocket|\w+Dep)\b"
)
"""What a parameter of a handler is given by the framework, not by the request."""
_MAX_MOUNTS: Final = 8


@dataclass(frozen=True, slots=True)
class OrmModel:
    name: str
    """Qualified name of the class (``app.models.user.User``)."""
    table: str
    columns: tuple[tuple[str, str], ...] = ()
    """``(attribute, column)`` pairs."""
    key: tuple[str, ...] = ()
    """The columns of its primary key."""
    framework: Framework = Framework.SQLALCHEMY
    relations: tuple[Relation, ...] = ()
    managers: tuple[str, ...] = ()
    """The attributes of the class that start a query (Django's ``objects``)."""

    @classmethod
    def of(cls, model: DeclaredModel) -> OrmModel:
        columns = tuple((attribute, field.name) for attribute, field in model.columns.items())
        key = tuple(dict.fromkeys(field.name for field in model.columns.values() if field.primary_key))
        return cls(model.name, model.table, columns, key, model.framework, model.relations, model.managers)

    def column(self, attribute: str) -> str | None:
        return next((column for name, column in self.columns if name == attribute), None)

    def relation(self, name: str, *, lookup: bool = False) -> Relation | None:
        """The relation the attribute ``name`` is, or (``lookup``) the one queries name so."""
        return next((r for r in self.relations if name == (r.lookup if lookup else r.attribute)), None)


class ApplicationFacts(Protocol):
    """What code analysis asks about the application a module belongs to."""

    def model(self, name: str, importer: str) -> OrmModel | None: ...

    def routes(self, module: str) -> tuple[Route, ...]: ...

    def returned(self, function: str, importer: str) -> Returned | None: ...

    def registered(self, module: str) -> tuple[int, ...]: ...


@dataclass(frozen=True, slots=True)
class Returned:
    """The row a function returns, as its annotation says (``-> Check``; ``-> tuple[Check, bool]``: the first of
    a tuple)."""

    model: OrmModel
    first: bool = False


class ApplicationIndex:
    """The models and routes of a repository (picklable; shipped to worker processes)."""

    __slots__ = ("_exports", "_models", "_registered", "_returns", "_routes")

    def __init__(
        self,
        modules: ModuleIndex,
        models: Iterable[OrmModel] = (),
        routes: Iterable[Route] = (),
        exports: Iterable[tuple[str, str]] = (),
        returns: Iterable[tuple[str, str, bool]] = (),
        registered: Iterable[tuple[str, int]] = (),
    ) -> None:
        self._exports = dict(exports)
        self._models = Declarations({m.name: m for m in models}, modules, self._exports)
        self._routes: dict[str, list[Route]] = defaultdict(list)  # by module
        for route in routes:
            self._routes[route.module].append(route)
        self._registered: dict[str, list[int]] = defaultdict(list)  # by module
        for module, line in registered:
            self._registered[module].append(line)
        self._returns = Declarations({f: (model, first) for f, model, first in returns}, modules, self._exports)

    @classmethod
    def build(
        cls, sources: Iterable[tuple[str, str]], paths: Iterable[str], scripts: Mapping[str, str] | None = None
    ) -> ApplicationIndex:
        """The index of ``sources`` (path, content), among the Python files ``paths`` of the repository, and of its
        JavaScript and TypeScript modules ``scripts``."""
        index = ModuleIndex.from_paths(paths)
        wanted = ((path, source) for path, source in sources if is_package(path) or _HINT.search(source))
        modules = orm_modules(wanted)
        exports = {name: target for module in modules for name, target in module.exports}
        classes = class_declarations(modules, index)
        declared = list(orm_models(modules, index, classes))
        models = [OrmModel.of(model) for model in declared]
        payloads = {p.name: p for m in modules for p in payload_classes(m.tree, m.name, m.aliases)}
        routing = [_module_routes(module) for module in modules]
        find = Declarations(payloads, index, exports).find
        rows = Declarations({model.name: model for model in models}, index, exports)
        returns = sorted(_returned_rows(modules, rows))
        given = _GivenModels(rows, Declarations({f: model for f, model, first in returns if not first}, index, exports))
        routes = _Routing(routing, index, exports, given).routes(find)
        if any("urlpatterns" in module.source for module in modules):
            tables = Declarations({model.name: model for model in declared}, index, exports)
            root = DjangoSettings.of(modules).root_urlconf
            routes.extend(django_routes(modules, classes, tables, index, root, find))
        express = express_routes(scripts or {})
        return cls(index, models, [*routes, *express.routes], sorted(exports.items()), returns, express.registered)

    @property
    def entries(
        self,
    ) -> tuple[
        tuple[OrmModel, ...],
        tuple[Route, ...],
        tuple[tuple[str, str], ...],
        tuple[tuple[str, str, bool], ...],
        tuple[tuple[str, int], ...],
    ]:
        """What the index holds besides the modules (for the scan cache)."""
        routes = tuple(route for owned in self._routes.values() for route in owned)
        returns = tuple((function, model, first) for function, (model, first) in self._returns.items())
        registered = tuple((module, line) for module, lines in self._registered.items() for line in lines)
        return tuple(self._models.values()), routes, tuple(self._exports.items()), returns, registered

    def model(self, name: str, importer: str) -> OrmModel | None:
        """The model a qualified name stands for in the module ``importer`` (re-exports are followed)."""
        return self._models.find(name, importer) if self._models else None

    def routes(self, module: str) -> tuple[Route, ...]:
        """The routes the functions of ``module`` handle."""
        return tuple(self._routes.get(module, ()))

    def registered(self, module: str) -> tuple[int, ...]:
        """The lines of ``module`` whose calls register the routes of an Express application, or mount a router."""
        return tuple(self._registered.get(module, ()))

    def returned(self, function: str, importer: str) -> Returned | None:
        """The row the function a name stands for in ``importer`` returns (``check = get_check(request, code)``)."""
        found = self._returns.find(function, importer) if self._returns else None
        model = self._models.get(found[0]) if found is not None else None
        return Returned(model, found[1]) if model is not None and found is not None else None


# ------------------------------------------------------------------------------------------------ routes
@dataclass(slots=True)
class _ModuleRoutes:
    module: PythonModule
    routers: dict[str, str] = member(default_factory=dict)
    """Router -> the prefix it is created with."""
    mounts: list[tuple[str, str, str, bool]] = member(default_factory=list)
    """``(router, the router mounted on it as the module names it, prefix, whether it replaces the router's own)``."""
    handlers: list[tuple[str, Route, _Payload]] = member(default_factory=list)
    """``(router, its route without the router's prefixes, what it exchanges)``."""
    dependencies: dict[str, ast.expr] = member(default_factory=dict)
    """``CurrentUser = Annotated[User, Depends(current_user)]``: parameters so annotated are no part of a request."""


@dataclass(frozen=True, slots=True)
class _Payload:
    """What the signature of a handler says it exchanges."""

    function: ast.FunctionDef | ast.AsyncFunctionDef
    answer: Answer
    """``response_model``, else the annotation of what the function returns."""

    @property
    def response(self) -> ast.expr | None:
        return self.answer.annotation


@dataclass(frozen=True, slots=True)
class _GivenModels:
    """The models of the rows dependencies give, by annotation or by what the function of the dependency returns."""

    rows: Declarations[OrmModel]
    returned: Declarations[str]

    def of(self, annotation: ast.expr | None, dependency: ast.Call, module: PythonModule) -> OrmModel | None:
        if annotation is not None:
            named, _ = _returned(annotation)
            found = self.rows.find(module.qualified(named), module.name)
            if found is not None:
                return found
        given = dependency.args[0] if dependency.args else keywords(dependency).get("dependency")
        name = self.returned.find(module.qualified(given), module.name) if given is not None else None
        return self.rows.get(name) if name is not None else None


class _Routing:
    """Composes the routes of every module with the prefixes their routers are mounted under."""

    def __init__(
        self, found: list[_ModuleRoutes], modules: ModuleIndex, exports: Mapping[str, str], given: _GivenModels
    ) -> None:
        self._found = found
        self._given = given
        routers = {name: prefix for routes in found for name, prefix in routes.routers.items()}
        self._routers = Declarations(routers, modules, exports)
        dependencies = {name: (node, routes.module) for routes in found for name, node in routes.dependencies.items()}
        self._dependencies = Declarations(dependencies, modules, exports)

    def routes(self, find: Find) -> list[Route]:
        routers = self._routers
        mounted: dict[str, list[tuple[str, str, bool]]] = defaultdict(list)
        for found in self._found:
            for parent, child, prefix, replaces in found.mounts:
                target = routers.resolve(child, found.module.name)
                owner = routers.resolve(parent, found.module.name)
                if target is not None and owner is not None:
                    mounted[target].append((owner, prefix, replaces))

        def prefixes(router: str, seen: tuple[str, ...] = ()) -> list[str]:
            own = routers.get(router, "")
            parents = [m for m in mounted.get(router, ()) if m[0] not in seen and len(seen) < _MAX_MOUNTS]
            if not parents:
                return [own]
            return [
                above + at + ("" if replaces else own)
                for parent, at, replaces in parents
                for above in prefixes(parent, (*seen, router))
            ]

        routes: list[Route] = []
        for found in self._found:
            for router, bare, payload in found.handlers:
                owner = routers.resolve(router, found.module.name)
                if owner is not None:
                    route = _with_payload(self._requested(bare, payload, found.module), payload, found.module, find)
                    rows = self._rows(payload.function, found.module)
                    if rows:
                        route = replace(
                            route, rows=returned_rows(payload.function, rows, payload.answer, found.module, find)
                        )
                    routes.extend(
                        replace(route, path=_path(prefix + route.path)) for prefix in dict.fromkeys(prefixes(owner))
                    )
        return routes

    def _rows(self, function: ast.FunctionDef | ast.AsyncFunctionDef, module: PythonModule) -> dict[str, OrmModel]:
        """The parameters of a handler a dependency gives a row of a model."""
        found: dict[str, OrmModel] = {}
        for argument, default in _arguments(function):
            annotation, owner = argument.annotation, module
            alias = self._dependencies.find(module.qualified(annotation), module.name) if annotation else None
            if alias is not None:
                annotation, owner = alias
            dependency = default if _is_given(default) else None
            if annotation is not None and _is_dependency(annotation):
                assert isinstance(annotation, ast.Subscript)
                assert isinstance(annotation.slice, ast.Tuple)
                annotation, *metadata = annotation.slice.elts
                dependency = next((m for m in metadata if _is_given(m)), dependency)
            if isinstance(dependency, ast.Call):
                model = self._given.of(annotation, dependency, owner)
                if model is not None:
                    found[argument.arg] = model
        return found

    def _requested(self, route: Route, payload: _Payload, module: PythonModule) -> Route:
        """The route without the inputs that are dependencies under a name of the code base."""
        given = {
            argument.arg
            for argument, _ in _arguments(payload.function)
            if argument.annotation is not None
            and self._dependencies.find(module.qualified(argument.annotation), module.name) is not None
        }
        return replace(route, inputs=tuple(i for i in route.inputs if i not in given)) if given else route


def _with_payload(route: Route, payload: _Payload, module: PythonModule, find: Find) -> Route:
    """The route with the fields it is sent and returns, where the models of its signature are the code base's."""
    request: list[SchemaField] = []
    parameters: list[SchemaField] = []
    for argument, default in _arguments(payload.function):
        if argument.arg in route.inputs:
            fields = payload_fields(argument.annotation, module.name, module.aliases, find)
            request.extend(fields)
            if not fields:
                parameters.append(annotated_field(argument.arg, argument.annotation, default))
    response = payload_fields(payload.response, module.name, module.aliases, find)
    if not response and payload.response is None:
        response = returned_keys(payload.function)
    summary = (ast.get_docstring(payload.function) or "").strip().split("\n\n", 1)[0]
    return replace(
        route,
        parameters=unique_fields(parameters),
        request=unique_fields(request),
        response=response,
        summary=" ".join(summary.split()),
    )


def _module_routes(declared: PythonModule) -> _ModuleRoutes:
    tree, module = declared.tree, declared.name
    found = _ModuleRoutes(declared)
    constants = _constants(tree)

    def text(node: ast.expr | None) -> str:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        return constants.get(node.id, "") if isinstance(node, ast.Name) else ""

    for statement in tree.body:
        if isinstance(statement, ast.Assign) and _is_dependency(statement.value):
            named = (t.id for t in statement.targets if isinstance(t, ast.Name))
            found.dependencies.update((f"{module}.{name}", statement.value) for name in named)
    for node in ast.walk(tree) if _ROUTING.search(declared.source) else ():
        if isinstance(node, ast.Assign | ast.AnnAssign) and isinstance(node.value, ast.Call):
            created = dotted(node.value.func).rpartition(".")[2]
            given = keywords(node.value)
            for target in node.targets if isinstance(node, ast.Assign) else [node.target]:
                if created in _ROUTERS and isinstance(target, ast.Name):
                    prefix = given.get("prefix") or given.get("url_prefix")
                    found.routers[f"{module}.{target.id}"] = text(prefix)
        elif isinstance(node, ast.Call) and node.args and isinstance(node.func, ast.Attribute):
            if node.func.attr not in _MOUNTS:
                continue
            given = keywords(node)
            replaces = "url_prefix" in given  # Flask's is instead of the blueprint's own, FastAPI's before it
            prefix = given.get("prefix") or given.get("url_prefix")
            found.mounts.append(
                (declared.qualified(node.func.value), declared.qualified(node.args[0]), text(prefix), replaces)
            )
    for scope, function in _functions(tree.body, ""):
        for decorator in function.decorator_list:
            if not isinstance(decorator, ast.Call) or not isinstance(decorator.func, ast.Attribute):
                continue
            given = keywords(decorator)
            path = decorator.args[0] if decorator.args else given.get("path") or given.get("rule")
            methods = _methods(decorator.func.attr, given.get("methods"))
            if methods and path is not None:
                route = Route(module, f"{module}.{scope}", methods, text(path), _request_parameters(function))
                returned = given.get("response_model") or function.returns
                payload = _Payload(function, Answer.of(returned, given))
                found.handlers.append((declared.qualified(decorator.func.value), route, payload))
    return found


def _methods(verb: str, given: ast.expr | None) -> tuple[str, ...]:
    if verb in _METHODS:
        return (verb.upper(),)
    if verb not in _ANY_METHOD:
        return ()
    elements = given.elts if isinstance(given, ast.List | ast.Tuple | ast.Set) else []
    named = (e.value.upper() for e in elements if isinstance(e, ast.Constant) and isinstance(e.value, str))
    return tuple(named) or ("GET",)


def _request_parameters(function: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[str, ...]:
    return tuple(
        argument.arg
        for argument, default in _arguments(function)
        if argument.arg not in ("self", "cls")
        and not (isinstance(default, ast.Call) and _DEPENDENCIES.search(dotted(default.func)))
        and not (argument.annotation is not None and _DEPENDENCIES.search(ast.unparse(argument.annotation)))
    )


def _arguments(function: ast.FunctionDef | ast.AsyncFunctionDef) -> list[tuple[ast.arg, ast.expr | None]]:
    """The parameters of a function, each with its default."""
    arguments = function.args
    positional = [*arguments.posonlyargs, *arguments.args]
    defaults: list[ast.expr | None] = [None] * (len(positional) - len(arguments.defaults))
    pairs = [*zip(positional, [*defaults, *arguments.defaults], strict=True)]
    return [*pairs, *zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True)]


def _functions(body: Iterable[ast.stmt], scope: str) -> Iterator[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]]:
    """The functions of a module by scope, as the Python frontend names them (``create_app.index``)."""
    for node in body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            name = f"{scope}.{node.name}" if scope else node.name
            yield name, node
            yield from _functions(node.body, name)
        elif isinstance(node, ast.ClassDef):
            yield from _functions(node.body, f"{scope}.{node.name}" if scope else node.name)


def _constants(tree: ast.Module) -> dict[str, str]:
    return {
        target.id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)
        for target in node.targets
        if isinstance(target, ast.Name)
    }


def _is_dependency(node: ast.expr) -> bool:
    """``Annotated[User, Depends(current_user)]``"""
    if not isinstance(node, ast.Subscript) or dotted(node.value).rpartition(".")[2] != "Annotated":
        return False
    metadata = node.slice.elts[1:] if isinstance(node.slice, ast.Tuple) else []
    return any(isinstance(m, ast.Call) and _DEPENDENCIES.fullmatch(dotted(m.func).rpartition(".")[2]) for m in metadata)


def _is_given(node: ast.expr | None) -> bool:
    """``Depends(current_user)``, ``Security(current_user, scopes=[...])``"""
    return isinstance(node, ast.Call) and dotted(node.func).rpartition(".")[2] in ("Depends", "Security")


def _path(path: str) -> str:
    """``/users/{user_id:int}`` and Flask's ``/users/<int:user_id>`` are ``/users/{user_id}``."""
    named = _CONVERTER.sub(lambda m: "{" + (m.group(1) or m.group(2)) + "}", path)
    return "/" + re.sub(r"/{2,}", "/", named).strip("/")


def _returned_rows(modules: Iterable[PythonModule], models: Declarations[OrmModel]) -> Iterator[tuple[str, str, bool]]:
    """``(function, model, first)`` of the functions of ``modules`` annotated to return a row of a model."""
    for module in modules:
        for statement in module.tree.body:
            if isinstance(statement, ast.FunctionDef | ast.AsyncFunctionDef) and statement.returns is not None:
                annotation, first = _returned(statement.returns)
                named = module.qualified(annotation) if isinstance(annotation, ast.Name | ast.Attribute) else ""
                model = models.find(named, module.name) if named else None
                if model is not None:
                    yield f"{module.name}.{statement.name}", model.name, first


def _returned(annotation: ast.expr) -> tuple[ast.expr, bool]:
    """What a return annotation names a row of: ``Check``, ``Check | None``, ``Optional[Check]``, ``"Check"``, the first
    of ``tuple[Check, bool]`` (``True``)."""
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            annotation = ast.parse(annotation.value, mode="eval").body
        except SyntaxError:
            return annotation, False
    if isinstance(annotation, ast.BinOp) and isinstance(annotation.op, ast.BitOr):
        sides = [
            a for a in (annotation.left, annotation.right) if not (isinstance(a, ast.Constant) and a.value is None)
        ]
        return _returned(sides[0]) if len(sides) == 1 else (annotation, False)
    if isinstance(annotation, ast.Subscript) and dotted(annotation.value).rpartition(".")[2] in ("Optional",):
        return _returned(annotation.slice)
    if isinstance(annotation, ast.Subscript) and dotted(annotation.value).rpartition(".")[2] in ("tuple", "Tuple"):
        elements = annotation.slice.elts if isinstance(annotation.slice, ast.Tuple) else [annotation.slice]
        return (elements[0], True) if elements else (annotation, False)
    return annotation, False


def application_digest(answer: object) -> str:
    """What the index answered, for the trace of a file (``""``: nothing)."""
    return hashlib.blake2b(repr(answer).encode(), digest_size=12).hexdigest() if answer else ""
