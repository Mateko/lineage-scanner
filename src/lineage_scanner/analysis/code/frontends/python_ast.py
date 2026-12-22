"""Python frontend built on the standard library :mod:`ast` module.

Besides call sites it performs lightweight static evaluation:

* import alias resolution (``pd.read_csv`` -> ``pandas.read_csv``),
* instance tracking (``s3 = boto3.client("s3"); s3.get_object()`` ->
  ``boto3.client().get_object``),
* constant propagation through names, f-strings, ``+``, ``%``, ``.format()``,
  ``os.path.join``, ``pathlib.Path`` and ``os.getenv`` defaults,
* assignment / return events used by the taint-based flow inference.
"""

from __future__ import annotations

import ast
import itertools
import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Final

from lineage_scanner.analysis.code.airflow import parse_dags
from lineage_scanner.analysis.code.alembic import parse_migrations
from lineage_scanner.analysis.code.dagster import parse_definitions
from lineage_scanner.analysis.code.model import (
    MODULE_SCOPE,
    Argument,
    Assignment,
    CallSite,
    CodeModel,
    FrontendError,
    FunctionDef,
    Return,
    StringLiteral,
)
from lineage_scanner.analysis.code.modules import import_aliases, is_package, module_name, statements
from lineage_scanner.analysis.code.orchestration import Dag, placeholder, source_text
from lineage_scanner.analysis.code.prefect import parse_flows
from lineage_scanner.analysis.code.python_source import parse_python

_PATH_JOINERS: Final = frozenset(
    {
        "os.path.join", "posixpath.join", "ntpath.join", "pathlib.Path", "pathlib.PurePath",
        "pathlib.PosixPath", "pathlib.PurePosixPath", "pathlib.WindowsPath", "upath.UPath",
        "urllib.parse.urljoin", "posixpath.normpath", "cloudpathlib.CloudPath",
        "cloudpathlib.S3Path", "cloudpathlib.GSPath", "cloudpathlib.AzureBlobPath",
    }
)  # fmt: skip
_PASSTHROUGH_FUNCTIONS: Final = frozenset(
    {
        "str", "os.fspath", "textwrap.dedent", "inspect.cleandoc", "sqlalchemy.text",
        "sqlalchemy.sql.text", "sqlalchemy.sql.expression.text", "os.path.expanduser",
        "os.path.abspath", "os.path.normpath", "os.path.realpath", "psycopg2.sql.SQL",
        "psycopg.sql.SQL", "sql.SQL",
    }
)  # fmt: skip
_PASSTHROUGH_METHODS: Final = frozenset(
    {"strip", "lstrip", "rstrip", "lower", "upper", "resolve", "absolute", "expanduser",
     "as_posix", "casefold", "as_uri"}
)  # fmt: skip
_ENV_GETTERS: Final = frozenset(
    {"os.getenv", "os.environ.get", "os.environ.setdefault", "decouple.config", "environs.Env.str"}
)
_SCALAR: Final = re.compile(r"[\d\-:T.+ ]+|true|false|none|null", re.IGNORECASE)
_FORMAT_FIELD: Final = re.compile(r"\{(?P<field>[A-Za-z_]\w*|\d*)(?:![rsa])?(?::[^{}]*)?\}")


@dataclass(frozen=True, slots=True)
class _Value:
    text: str
    static: bool = True


@dataclass(frozen=True, slots=True)
class _Scope:
    key: str
    kind: str  # "module" | "class" | "function"


class _ImportTable:
    """Maps local aliases to fully qualified names (relative imports resolved against ``module``)."""

    def __init__(self, tree: ast.Module, module: str = "", *, is_package: bool = False) -> None:
        self._aliases = import_aliases(statements(tree.body), module, package=is_package)

    @property
    def aliases(self) -> dict[str, str]:
        return dict(self._aliases)

    def qualify(self, dotted: str) -> str:
        return self.resolve(dotted)[0]

    def resolve(self, dotted: str) -> tuple[str, bool]:
        """Qualified name of ``dotted`` and whether its head is an imported name."""
        head, sep, rest = dotted.partition(".")
        target = self._aliases.get(head)
        if target is None:
            return dotted, False
        return (f"{target}{sep}{rest}" if rest else target), True


class PythonFrontend:
    """:class:`~lineage_scanner.analysis.code.model.Frontend` for Python."""

    name = "python-ast"

    def parse(self, source: str, path: str) -> CodeModel:
        try:
            tree = parse_python(source, path)
        except (SyntaxError, ValueError, RecursionError, MemoryError) as error:
            raise FrontendError(f"{path}: cannot parse Python: {error}") from error
        imports = _ImportTable(tree, module_name(path), is_package=is_package(path))
        model = self._visit(tree, source, imports, {}, path)
        hints = parameter_hints(model)
        model = self._visit(tree, source, imports, hints, path) if hints else model
        model.imports = imports.aliases
        if isinstance(tree, ast.Module):
            model.dags = _workflows(tree, source, path, model.diagnostics)
            main = PurePosixPath(path).name == "__main__.py" or any(map(_is_main_guard, tree.body))
            model.entry_point = main or _is_command(path, tree)
        return model

    @staticmethod
    def _visit(
        tree: ast.AST, source: str, imports: _ImportTable, hints: Mapping[str, Mapping[str, str]], path: str
    ) -> CodeModel:
        visitor = _Visitor(source, imports, hints)
        try:
            visitor.visit(tree)
        except RecursionError as error:
            raise FrontendError(f"{path}: expression nesting too deep") from error
        return visitor.model


def parameter_hints(model: CodeModel) -> dict[str, dict[str, str]]:
    """Constant arguments passed to local functions, when every call site agrees.

    ``save(df, "out.parquet")`` lets ``def save(frame, target): frame.to_parquet(target)``
    resolve ``target`` to ``out.parquet`` on the second pass.
    """
    functions = {f.scope: f for f in model.functions}
    by_name = {f.name: f.scope for f in model.functions if f.class_name is None}
    observed: dict[str, dict[str, set[str | None]]] = defaultdict(lambda: defaultdict(set))
    calls_per_function: dict[str, int] = defaultdict(int)
    for call in model.calls:
        scope = _local_target(call, by_name, functions)
        if scope is None:
            continue
        function = functions[scope]
        calls_per_function[scope] += 1
        offset = 1 if function.is_method and call.via_attribute else 0
        seen: dict[str, str | None] = dict.fromkeys(function.params[offset:])
        for argument in call.arguments:
            if argument.keyword in seen:
                seen[argument.keyword] = argument.value
            elif argument.keyword is None and argument.position is not None:
                index = argument.position + offset
                if index < len(function.params):
                    seen[function.params[index]] = argument.value
        for param, value in seen.items():
            observed[scope][param].add(value)
    hints: dict[str, dict[str, str]] = {}
    for scope, params in observed.items():
        resolved = {
            param: value
            for param, values in params.items()
            if len(values) == 1 and (value := next(iter(values))) is not None and _is_identifier_like(value)
        }
        if resolved:
            hints[scope] = resolved
    return hints


def _is_identifier_like(value: str) -> bool:
    """Propagate dataset identifiers (paths, URIs, tables, SQL) - not run-time scalars such as dates."""
    text = value.strip()
    if not text or _SCALAR.fullmatch(text):
        return False
    return any(marker in text for marker in ("/", "\\", "://", ".")) or " " in text.strip()


def _local_target(call: CallSite, by_name: Mapping[str, str], functions: Mapping[str, FunctionDef]) -> str | None:
    if not call.via_attribute:
        return by_name.get(call.callee)
    if call.callee.startswith("self.") and "." in call.scope:
        candidate = f"{call.scope.rsplit('.', 1)[0]}.{call.callee.split('.', 1)[1]}"
        return candidate if candidate in functions else None
    return None


class _Visitor(ast.NodeVisitor):
    def __init__(self, source: str, imports: _ImportTable, hints: Mapping[str, Mapping[str, str]]) -> None:
        self.model = CodeModel(language="python")
        self._hints = hints
        self._lines = source.splitlines()
        self._imports = imports
        self._seq = itertools.count(1)
        self._call_ids: dict[int, int] = {}
        self._call_args: dict[int, tuple[Argument, ...]] = {}
        self._scopes: list[_Scope] = [_Scope(MODULE_SCOPE, "module")]
        self._env: defaultdict[str, dict[str, _Value]] = defaultdict(dict)
        self._instances: defaultdict[str, dict[str, str]] = defaultdict(dict)
        self._docstrings: set[int] = set()

    # ------------------------------------------------------------- scopes
    @property
    def _scope(self) -> _Scope:
        return self._scopes[-1]

    @property
    def _class_key(self) -> str | None:
        return next((s.key for s in reversed(self._scopes) if s.kind == "class"), None)

    def _child_key(self, name: str) -> str:
        parent = self._scope.key
        return name if parent == MODULE_SCOPE else f"{parent}.{name}"

    def _visible_scopes(self) -> Iterator[_Scope]:
        innermost = True
        for scope in reversed(self._scopes):
            if scope.kind != "class" or innermost:
                yield scope
            innermost = False

    # ---------------------------------------------------------- structure
    def visit_Module(self, node: ast.Module) -> None:
        self._mark_docstring(node.body)
        self._seed_constants(node.body)
        self.generic_visit(node)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        for child in (*node.decorator_list, *node.bases, *node.keywords):
            self.visit(child)
        self._scopes.append(_Scope(self._child_key(node.name), "class"))
        self._mark_docstring(node.body)
        self._seed_constants(node.body)
        for statement in node.body:
            self.visit(statement)
        self._scopes.pop()

    def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        for child in (*node.decorator_list, *node.args.defaults, *node.args.kw_defaults):
            if child is not None:
                self.visit(child)
        key = self._child_key(node.name)
        class_key = self._scope.key if self._scope.kind == "class" else None
        arguments = node.args
        declared = (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs)
        params = tuple(a.arg for a in declared)
        annotations = tuple((a.arg, source_text(a.annotation)) for a in declared if a.annotation is not None)
        self.model.functions.append(
            FunctionDef(key, node.name, params, node.lineno, class_name=class_key, annotations=annotations)
        )
        self._scopes.append(_Scope(key, "function"))
        self._seed_defaults(arguments)
        for param, value in self._hints.get(key, {}).items():
            self._env[key][param] = _Value(value, static=False)
        self._mark_docstring(node.body)
        for statement in node.body:
            self.visit(statement)
        self._scopes.pop()

    visit_AsyncFunctionDef = visit_FunctionDef  # noqa: N815

    # -------------------------------------------------------- statements
    def visit_Assign(self, node: ast.Assign) -> None:
        self.visit(node.value)
        for target in node.targets:
            self.visit(target)
        self._record_assignment(node.targets, node.value, node.lineno)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if node.value is not None:
            self.visit(node.value)
            self._record_assignment([node.target], node.value, node.lineno)

    def visit_AugAssign(self, node: ast.AugAssign) -> None:
        self.visit(node.value)
        names, inputs = self._refs(node.value)
        targets = tuple(self._target_names(node.target))
        self._emit_assignment(targets, names | set(targets), inputs, None, node.lineno)

    def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
        self.visit(node.value)
        self._record_assignment([node.target], node.value, node.lineno)

    def visit_With(self, node: ast.With | ast.AsyncWith) -> None:
        for item in node.items:
            self.visit(item.context_expr)
            if item.optional_vars is not None:
                self._record_assignment([item.optional_vars], item.context_expr, node.lineno)
        for statement in node.body:
            self.visit(statement)

    visit_AsyncWith = visit_With  # noqa: N815

    def visit_For(self, node: ast.For | ast.AsyncFor) -> None:
        self.visit(node.iter)
        self._record_assignment([node.target], node.iter, node.lineno)
        for statement in (*node.body, *node.orelse):
            self.visit(statement)

    visit_AsyncFor = visit_For  # noqa: N815

    def visit_Return(self, node: ast.Return) -> None:
        if node.value is None:
            return
        self.visit(node.value)
        names, inputs = self._refs(node.value)
        self.model.returns.append(
            Return(next(self._seq), self._scope.key, frozenset(names), frozenset(inputs), node.lineno)
        )

    # ------------------------------------------------------- expressions
    def visit_Call(self, node: ast.Call) -> None:
        self.generic_visit(node)
        call_id = next(self._seq)
        self._call_ids[id(node)] = call_id
        arguments = self._arguments(node)
        self._call_args[id(node)] = arguments
        func = node.func
        receiver_arguments: tuple[Argument, ...] = ()
        if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Call):
            receiver_arguments = self._call_args.get(id(func.value), ())
        receiver = func.value if isinstance(func, ast.Attribute) else func
        parts: list[ast.AST] = [*node.args, *(k.value for k in node.keywords)]
        if not isinstance(receiver, ast.Name) or isinstance(func, ast.Attribute):
            parts.append(receiver)
        names, inputs = self._refs_many(parts)
        callee, qualified = self._callee(func)
        self.model.calls.append(
            CallSite(
                id=call_id,
                callee=callee,
                arguments=arguments,
                line=node.lineno,
                column=node.col_offset,
                scope=self._scope.key,
                receiver_arguments=receiver_arguments,
                names=frozenset(names),
                inputs=frozenset(inputs),
                text=self._line(node.lineno),
                via_attribute=isinstance(func, ast.Attribute),
                qualified=qualified,
            )
        )

    def visit_Constant(self, node: ast.Constant) -> None:
        if isinstance(node.value, str) and id(node) not in self._docstrings and node.value.strip():
            self.model.literals.append(StringLiteral(node.value, node.lineno, self._scope.key))

    def visit_JoinedStr(self, node: ast.JoinedStr) -> None:
        value = self._eval(node)
        if value is not None and value.text.strip():
            self.model.literals.append(StringLiteral(value.text, node.lineno, self._scope.key))
        for part in node.values:
            if isinstance(part, ast.FormattedValue):
                self.visit(part.value)

    # ------------------------------------------------------------ helpers
    def _line(self, lineno: int) -> str:
        return self._lines[lineno - 1].strip() if 0 < lineno <= len(self._lines) else ""

    def _mark_docstring(self, body: list[ast.stmt]) -> None:
        if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
            self._docstrings.add(id(body[0].value))

    def _seed_constants(self, body: Iterable[ast.stmt]) -> None:
        """Pre-pass so functions can use constants defined later in the module."""
        env = self._env[self._scope.key]
        for statement in body:
            value_node: ast.expr | None = None
            targets: list[ast.expr] = []
            if isinstance(statement, ast.Assign):
                value_node, targets = statement.value, statement.targets
            elif isinstance(statement, ast.AnnAssign) and statement.value is not None:
                value_node, targets = statement.value, [statement.target]
            if value_node is None:
                continue
            value = self._eval(value_node)
            for target in targets:
                if isinstance(target, ast.Name) and value is not None:
                    env.setdefault(target.id, value)

    def _seed_defaults(self, arguments: ast.arguments) -> None:
        positional = [*arguments.posonlyargs, *arguments.args]
        pairs = list(zip(positional[len(positional) - len(arguments.defaults) :], arguments.defaults, strict=True))
        pairs += [(a, d) for a, d in zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True) if d is not None]
        env = self._env[self._scope.key]
        for arg, default in pairs:
            value = self._eval(default)
            if value is not None:
                env[arg.arg] = _Value(value.text, static=False)

    def _record_assignment(self, targets: list[ast.expr], value: ast.expr, line: int) -> None:
        names, inputs = self._refs(value)
        resolved = self._eval(value)
        flat: list[str] = []
        augment = False
        for target in targets:
            flat.extend(self._target_names(target))
            augment = augment or isinstance(target, ast.Subscript)
        for target in targets:
            self._bind(target, value, resolved)
        if augment:
            names |= set(flat)
        static_value = resolved.text if resolved is not None and resolved.static else None
        self._emit_assignment(tuple(flat), names, inputs, static_value, line)

    def _emit_assignment(
        self, targets: tuple[str, ...], names: set[str], inputs: set[int], value: str | None, line: int
    ) -> None:
        if not targets:
            return
        self.model.assignments.append(
            Assignment(
                id=next(self._seq),
                targets=targets,
                scope=self._scope.key,
                names=frozenset(names),
                inputs=frozenset(inputs),
                value=value,
                line=line,
            )
        )

    def _bind(self, target: ast.expr, value: ast.expr, resolved: _Value | None) -> None:
        """Update the constant environment and instance table for ``target``."""
        key: str | None = None
        name: str | None = None
        if isinstance(target, ast.Name):
            key, name = self._scope.key, target.id
        elif (
            isinstance(target, ast.Attribute)
            and isinstance(target.value, ast.Name)
            and target.value.id in {"self", "cls"}
            and self._class_key
        ):
            key, name = self._class_key, f"self.{target.attr}"
        if key is None or name is None:
            return
        if resolved is not None:
            self._env[key][name] = resolved
        else:
            self._env[key].pop(name, None)
        if isinstance(value, ast.Call):
            self._instances[key][name] = self._callee(value.func)[0] + "()"
        else:
            self._instances[key].pop(name, None)

    def _target_names(self, target: ast.expr) -> Iterator[str]:
        match target:
            case ast.Name(id=name):
                yield name
            case ast.Starred(value=inner):
                yield from self._target_names(inner)
            case ast.Tuple(elts=elts) | ast.List(elts=elts):
                for element in elts:
                    yield from self._target_names(element)
            case ast.Attribute() | ast.Subscript():
                dotted = self._attribute_name(target.value if isinstance(target, ast.Subscript) else target)
                if dotted:
                    yield dotted
            case _:
                return

    def _attribute_name(self, node: ast.expr) -> str | None:
        parts: list[str] = []
        while isinstance(node, ast.Attribute):
            parts.append(node.attr)
            node = node.value
        if not isinstance(node, ast.Name):
            return None
        parts.append(node.id)
        return ".".join(reversed(parts))

    def _refs(self, node: ast.AST) -> tuple[set[str], set[int]]:
        return self._refs_many([node])

    def _refs_many(self, nodes: Iterable[ast.AST]) -> tuple[set[str], set[int]]:
        names: set[str] = set()
        inputs: set[int] = set()
        stack = list(nodes)
        while stack:
            current = stack.pop()
            if isinstance(current, ast.Call) and id(current) in self._call_ids:
                inputs.add(self._call_ids[id(current)])
                continue
            if isinstance(current, ast.Name):
                names.add(current.id)
                continue
            if isinstance(current, ast.Attribute):
                dotted = self._attribute_name(current)
                if dotted:
                    names.add(dotted)
            stack.extend(ast.iter_child_nodes(current))
        return names, inputs

    def _arguments(self, node: ast.Call) -> tuple[Argument, ...]:
        arguments = [
            self._argument(arg, position=index, keyword=None)
            for index, arg in enumerate(node.args)
            if not isinstance(arg, ast.Starred)
        ]
        arguments.extend(self._argument(kw.value, position=None, keyword=kw.arg) for kw in node.keywords if kw.arg)
        return tuple(arguments)

    def _argument(self, node: ast.expr, *, position: int | None, keyword: str | None) -> Argument:
        resolved = self._eval(node)
        values: tuple[str, ...] = ()
        if isinstance(node, ast.List | ast.Tuple | ast.Set):
            evaluated = [self._eval(element) for element in node.elts]
            values = tuple(v.text for v in evaluated if v is not None)
        names, inputs = self._refs(node)
        literals = tuple(n.value for n in ast.walk(node) if isinstance(n, ast.Constant) and isinstance(n.value, str))
        return Argument(
            value=resolved.text if resolved is not None else None,
            position=position,
            keyword=keyword,
            values=values,
            static=resolved.static if resolved is not None else False,
            names=frozenset(names),
            inputs=frozenset(inputs),
            expression=source_text(node),
            line=node.lineno,
            literals=literals,
        )

    # ----------------------------------------------------------- naming
    def _dotted(self, node: ast.expr) -> str:
        match node:
            case ast.Name(id=name):
                return name
            case ast.Attribute(value=value, attr=attr):
                return f"{self._dotted(value)}.{attr}"
            case ast.Call(func=func):
                return f"{self._dotted(func)}()"
            case ast.Subscript(value=value):
                return f"{self._dotted(value)}[]"
            case ast.Constant(value=str()):
                return "str"
            case _:
                return "<expr>"

    def _callee(self, func: ast.expr) -> tuple[str, bool]:
        """Qualified callee name, and whether it was resolved through an import or a tracked instance."""
        dotted = self._dotted(func)
        head, sep, rest = dotted.partition(".")
        if head in {"self", "cls"} and rest:
            attr, sep2, tail = rest.partition(".")
            instance = self._lookup_instance(f"self.{attr}")
            if instance and tail:
                return f"{instance}{sep2}{tail}", True
            return dotted, False
        instance = self._lookup_instance(head)
        if instance is not None and rest:
            return f"{instance}{sep}{rest}", True
        return self._imports.resolve(dotted)

    def _lookup_instance(self, name: str) -> str | None:
        if name.startswith("self."):
            class_key = self._class_key
            return self._instances[class_key].get(name) if class_key else None
        for scope in self._visible_scopes():
            found = self._instances[scope.key].get(name)
            if found is not None:
                return found
        return None

    def _lookup(self, name: str) -> _Value | None:
        if name.startswith(("self.", "cls.")):
            class_key = self._class_key
            if class_key is None:
                return None
            env = self._env[class_key]
            return env.get(f"self.{name.split('.', 1)[1]}") or env.get(name.split(".", 1)[1])
        for scope in self._visible_scopes():
            found = self._env[scope.key].get(name)
            if found is not None:
                return found
        head, _, attr = name.partition(".")
        if attr and head in self._env:
            return self._env[head].get(attr)
        return None

    # ------------------------------------------------------- evaluation
    def _eval(self, node: ast.expr | None) -> _Value | None:
        match node:
            case None:
                return None
            case ast.Constant(value=bool()):
                return None
            case ast.Constant(value=str() | int() | float() as constant):
                return _Value(str(constant))
            case ast.JoinedStr(values=values):
                return self._eval_fstring(values)
            case ast.BinOp(left=left, op=ast.Add(), right=right):
                return self._concat(left, right, "")
            case ast.BinOp(left=left, op=ast.Div(), right=right):
                return self._concat(left, right, "/")
            case ast.BinOp(left=left, op=ast.Mod()):
                template = self._eval(left)
                return _Value(template.text, static=False) if template else None
            case ast.Name(id=name):
                return self._lookup(name)
            case ast.Attribute():
                dotted = self._attribute_name(node)
                if dotted and self._imports.qualify(dotted) == "os.devnull":
                    return _Value("/dev/null")
                return self._lookup(dotted) if dotted else None
            case ast.Call():
                return self._eval_call(node)
            case ast.Subscript(value=value, slice=key):
                if self._imports.qualify(self._dotted(value)) == "os.environ":
                    resolved = self._eval(key)
                    return _Value("${" + resolved.text + "}", static=False) if resolved else None
                return None
            case _:
                return None

    def _eval_fstring(self, values: list[ast.expr]) -> _Value:
        parts: list[str] = []
        static = True
        for part in values:
            if isinstance(part, ast.Constant):
                parts.append(str(part.value))
            elif isinstance(part, ast.FormattedValue):
                resolved = self._eval(part.value)
                if resolved is not None:
                    parts.append(resolved.text)
                    static = static and resolved.static
                else:
                    parts.append(placeholder(part.value))
                    static = False
        return _Value("".join(parts), static)

    def _concat(self, left: ast.expr, right: ast.expr, separator: str) -> _Value | None:
        lhs, rhs = self._eval(left), self._eval(right)
        if lhs is None and rhs is None:
            return None
        left_text = lhs.text if lhs else placeholder(left)
        right_text = rhs.text if rhs else placeholder(right)
        if separator:
            left_text, right_text = left_text.rstrip(separator), right_text.lstrip(separator)
        static = bool(lhs and rhs and lhs.static and rhs.static)
        return _Value(f"{left_text}{separator}{right_text}", static)

    def _eval_call(self, node: ast.Call) -> _Value | None:
        callee = self._callee(node.func)[0]
        args = [self._eval(arg) for arg in node.args]
        keywords = {kw.arg: kw.value for kw in node.keywords if kw.arg}
        if callee in _ENV_GETTERS or callee.endswith((".getenv", "environ.get")):
            default = args[1] if len(args) > 1 else self._eval(keywords.get("default"))
            if default is not None:
                return _Value(default.text, static=False)
            return _Value("${" + args[0].text + "}", static=False) if args and args[0] else None
        if callee in _PATH_JOINERS:
            return self._join(node.args, args)
        if callee in _PASSTHROUGH_FUNCTIONS:
            return args[0] if args else None
        if not isinstance(node.func, ast.Attribute):
            return None
        method = node.func.attr
        if method in _PASSTHROUGH_METHODS:
            return self._eval(node.func.value)
        if method == "joinpath":
            return self._join([node.func.value, *node.args], [self._eval(node.func.value), *args])
        if method == "format":
            template = self._eval(node.func.value)
            return self._format(template, node) if template else None
        if method == "join" and len(node.args) == 1 and isinstance(node.args[0], ast.List | ast.Tuple):
            separator = self._eval(node.func.value)
            items = [self._eval(e) for e in node.args[0].elts]
            if separator is not None and all(items):
                return _Value(separator.text.join(i.text for i in items if i), separator.static)
        return None

    def _join(self, nodes: list[ast.expr], values: list[_Value | None]) -> _Value | None:
        if not values or all(v is None for v in values):
            return None
        parts = [v.text if v else placeholder(n) for n, v in zip(nodes, values, strict=False)]
        text = parts[0].rstrip("/")
        for part in parts[1:]:
            text = part if part.startswith("/") else f"{text}/{part.lstrip('/')}"
        return _Value(text, all(v is not None and v.static for v in values))

    def _format(self, template: _Value, node: ast.Call) -> _Value:
        positional = [self._eval(arg) for arg in node.args]
        keywords = {kw.arg: self._eval(kw.value) for kw in node.keywords if kw.arg}
        counter = itertools.count()
        static = template.static

        def substitute(match: re.Match[str]) -> str:
            nonlocal static
            field = match.group("field")
            value: _Value | None
            if field == "":
                index = next(counter)
                value = positional[index] if index < len(positional) else None
            elif field.isdigit():
                index = int(field)
                value = positional[index] if index < len(positional) else None
            else:
                value = keywords.get(field)
            if value is None:
                static = False
                return match.group(0)
            static = static and value.static
            return value.text

        return _Value(_FORMAT_FIELD.sub(substitute, template.text), static)


_WORKFLOW_PARSERS: Final = (("airflow", parse_dags), ("dagster", parse_definitions), ("prefect", parse_flows))


def _workflows(tree: ast.Module, source: str, path: str, diagnostics: list[str]) -> tuple[Dag, ...]:
    """Airflow DAGs, Dagster assets / jobs, Prefect flows and Alembic revisions the module defines (frameworks it
    mentions)."""
    found: list[Dag] = []
    for framework, parse in _WORKFLOW_PARSERS:
        if framework in source:
            try:
                found.extend(parse(tree))
            except RecursionError:
                diagnostics.append(f"{path}: {framework} workflow structure too deeply nested")
    if "alembic" in source:
        found.extend(parse_migrations(tree, path))
    return tuple(found)


def _is_command(path: str, tree: ast.Module) -> bool:
    """A command of Django's ``manage.py``: the class ``Command`` of a module of ``<app>/management/commands/`` whose
    name does not start with ``_``."""
    parts = PurePosixPath(path).parts
    named = len(parts) >= 3 and parts[-3:-1] == ("management", "commands") and not parts[-1].startswith("_")
    return named and any(isinstance(n, ast.ClassDef) and n.name == "Command" for n in tree.body)


def _is_main_guard(node: ast.stmt) -> bool:
    """``if __name__ == "__main__":``"""
    return isinstance(node, ast.If) and "__main__" in ast.dump(node.test) and "__name__" in ast.dump(node.test)
