"""Terraform modules: HCL expressions evaluated against a module's variables, locals and resources.

A Terraform module is a directory whose ``.tf`` files share one namespace. :class:`TerraformIndex` evaluates,
once per scan, what every module declares: variable defaults (overridden by ``terraform.tfvars`` and
``*.auto.tfvars``, which Terraform loads automatically), locals, and the arguments of each resource and data
source - every ``for_each`` / ``count`` instance - into plain values. Extractors and schema providers then
evaluate a file's expressions with an :class:`Evaluator` bound to that index, so references across the files
of a module resolve.

Whatever stays unknown (a variable without default, an attribute the provider computes, ``module.x.y``) is an
:class:`Unknown`; inside strings it renders as ``{var.env}``, the placeholder convention of dataset names, so
``"raw-${var.env}"`` names the dynamic dataset ``raw-{var.env}``. Module calls are not instantiated: a child
module's variables keep their defaults.
"""

from __future__ import annotations

import base64
import hashlib
import json
import posixpath
import re
from collections.abc import Callable, Container, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Final, Protocol

import yaml

from lineage_scanner.analysis.iac.hcl import (
    SPLAT_ITEM,
    Attribute,
    Binary,
    Block,
    Body,
    Call,
    Conditional,
    Expr,
    ForExpr,
    GetAttr,
    Index,
    Literal,
    ObjectExpr,
    Splat,
    Template,
    TemplateFor,
    TemplateIf,
    TemplatePart,
    TupleExpr,
    Unary,
    Variable,
    parse,
    parse_template,
)

_MAX_INSTANCES: Final = 64
_MAX_FILE_BYTES: Final = 2 * 1024 * 1024
_MAX_DEPTH: Final = 64
_MAX_LISTING: Final = 5000
_LABEL: Final = re.compile(r"[^\w.\-]+")
_AUTO_VARS: Final = re.compile(r"(?:^terraform\.tfvars|\.auto\.tfvars)$")


@dataclass(frozen=True, slots=True)
class Unknown:
    """A value only known when Terraform runs; ``label`` names it (``var.env``, ``aws_s3_bucket.raw.arn``)."""

    label: str = "?"

    def render(self) -> str:
        return "{" + (_LABEL.sub("", self.label) or "?") + "}"


type Value = str | int | float | bool | list[Value] | dict[str, Value] | Unknown | None


class TerraformSymbols(Protocol):
    """What evaluation needs from the repository: module symbols, and the files ``file()`` / ``fileset()`` see.

    Paths are relative to the repository root.
    """

    def symbol(self, directory: str, address: str) -> Value: ...

    def read(self, path: str) -> str | None: ...

    def files(self, directory: str) -> tuple[str, ...]: ...


def render(value: Value) -> str:
    """A value as text: unknowns become ``{label}`` placeholders, collections JSON."""
    if isinstance(value, Unknown):
        return value.render()
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    if isinstance(value, int | float):
        return str(value)
    return json.dumps(value, default=_json_default, ensure_ascii=False)


def digest(value: Value) -> str:
    """Stable digest of a value (incremental-scan traces)."""
    text = json.dumps(value, default=_json_default, sort_keys=True, ensure_ascii=False)
    return hashlib.blake2b(text.encode(), digest_size=12).hexdigest()


def _json_default(value: object) -> object:
    return value.render() if isinstance(value, Unknown) else str(value)


# ------------------------------------------------------------------ namespaces


@dataclass(frozen=True, slots=True)
class _Namespace:
    """A partially written reference: ``var``, ``data.aws_s3_bucket``, ``aws_s3_bucket`` ..."""

    path: str
    symbolic: bool  # resolves through the module's symbols (``var.x``, ``local.x``, ``<type>.<name>``)


_SYMBOL_ROOTS: Final = {"var": 1, "local": 1, "data": 2}  # attribute steps after the root forming one symbol
_UNKNOWN_ROOTS: Final = frozenset({"module", "self", "terraform", "count", "each"})


class Evaluator:
    """Evaluates expressions of one module (``directory``) with optional local bindings."""

    __slots__ = ("_bindings", "_depth", "directory", "symbols")

    def __init__(self, symbols: TerraformSymbols, directory: str, bindings: Mapping[str, Value] | None = None) -> None:
        self.symbols = symbols
        self.directory = directory
        self._bindings: dict[str, Value] = dict(bindings or {})
        self._depth = 0

    def bind(self, **names: Value) -> Evaluator:
        return Evaluator(self.symbols, self.directory, {**self._bindings, **names})

    def text(self, expr: Expr | None) -> str:
        return render(self.evaluate(expr)) if expr is not None else ""

    def evaluate(self, expr: Expr | None) -> Value:
        if expr is None:
            return None
        if self._depth > _MAX_DEPTH:
            return Unknown("depth")
        self._depth += 1
        try:
            value = self._evaluate(expr)
        except (TypeError, ValueError, KeyError, IndexError, ZeroDivisionError, OverflowError, RecursionError):
            value = Unknown(_label(expr))
        finally:
            self._depth -= 1
        return Unknown(value.path) if isinstance(value, _Namespace) else value

    def _evaluate(self, expr: Expr) -> Value | _Namespace:
        match expr:
            case Literal(value):
                return value
            case Template(parts):
                return self._template(parts)
            case TupleExpr(items):
                return [self.evaluate(item) for item in items]
            case ObjectExpr(items):
                return {render(self.evaluate(key)): self.evaluate(value) for key, value in items}
            case Variable(name):
                return self._variable(name)
            case GetAttr(target, name):
                return self._attribute(self._evaluate(target), name, expr)
            case Index(target, key):
                return self._index(self._evaluate(target), self.evaluate(key), expr)
            case Splat(target, each):
                return self._splat(self.evaluate(target), each)
            case Call(name, args, expand):
                return self._call(name, args, expand=expand)
            case ForExpr():
                return self._for(expr)
            case Conditional(condition, then, otherwise):
                test = self.evaluate(condition)
                if isinstance(test, bool):
                    return self.evaluate(then if test else otherwise)
                return Unknown(_label(expr))
            case Binary(operator, left, right):
                return _binary(operator, self.evaluate(left), self.evaluate(right), expr)
            case Unary(operator, operand):
                result = self.evaluate(operand)
                if operator == "!" and isinstance(result, bool):
                    return not result
                if operator == "-" and isinstance(result, int | float) and not isinstance(result, bool):
                    return -result
                return Unknown(_label(expr))
        return Unknown("expr")  # Raw: the parser could not read the expression

    # ---------------------------------------------------------- references
    def _variable(self, name: str) -> Value | _Namespace:
        if name in self._bindings:
            return self._bindings[name]
        if name == "path":
            return {"module": self.directory or ".", "root": self.directory or ".", "cwd": self.directory or "."}
        if name in _UNKNOWN_ROOTS:
            return Unknown(name)
        return _Namespace(name, symbolic=True)

    def _attribute(self, target: Value | _Namespace, name: str, expr: Expr) -> Value | _Namespace:
        if isinstance(target, _Namespace):
            path = f"{target.path}.{name}"
            root = target.path.split(".", 1)[0]
            steps = _SYMBOL_ROOTS.get(root, 1)
            if path.count(".") < steps:
                return _Namespace(path, symbolic=True)
            return self.symbols.symbol(self.directory, path)
        if isinstance(target, Mapping):
            return target[name] if name in target else Unknown(_label(expr))
        if isinstance(target, list) and len(target) == 1 and isinstance(target[0], Mapping):  # block lists
            return self._attribute(target[0], name, expr)
        return Unknown(_label(expr))

    def _index(self, target: Value | _Namespace, key: Value, expr: Expr) -> Value:
        if isinstance(target, Mapping) and isinstance(key, str | int) and not isinstance(key, bool):
            return target.get(str(key), Unknown(_label(expr)))
        if isinstance(target, list) and isinstance(key, int) and not isinstance(key, bool):
            return target[key] if -len(target) <= key < len(target) else Unknown(_label(expr))
        return Unknown(_label(expr))

    def _splat(self, target: Value, each: Expr) -> Value:
        if isinstance(target, Unknown):
            return target
        items = target if isinstance(target, list) else list(target.values()) if isinstance(target, dict) else (
            [] if target is None else [target])  # fmt: skip
        return [self.bind(**{SPLAT_ITEM: item}).evaluate(each) for item in items]

    # ----------------------------------------------------------- templates
    def _template(self, parts: Sequence[TemplatePart]) -> str:
        out: list[str] = []
        for part in parts:
            if isinstance(part, str):
                out.append(part)
            elif isinstance(part, TemplateIf):
                test = self.evaluate(part.condition)
                branch = part.then if test is True or isinstance(test, Unknown) else part.otherwise
                out.append(self._template(branch))
            elif isinstance(part, TemplateFor):
                for key, value in _iterate(self.evaluate(part.collection)):
                    names = {part.value: value} | ({part.key: key} if part.key else {})
                    out.append(self.bind(**names)._template(part.body))
            else:
                out.append(render(self.evaluate(part)))
        return "".join(out)

    def _for(self, expr: ForExpr) -> Value:
        collection = self.evaluate(expr.collection)
        if isinstance(collection, Unknown):
            return collection
        tuple_result: list[Value] = []
        object_result: dict[str, Value] = {}
        for key, value in _iterate(collection):
            scope = self.bind(**({expr.value: value} | ({expr.key: key} if expr.key else {})))
            if expr.condition is not None and scope.evaluate(expr.condition) is not True:
                continue
            if expr.result_key is None:
                tuple_result.append(scope.evaluate(expr.result))
                continue
            name = render(scope.evaluate(expr.result_key))
            if expr.group:
                grouped = object_result.setdefault(name, [])
                if isinstance(grouped, list):
                    grouped.append(scope.evaluate(expr.result))
            else:
                object_result[name] = scope.evaluate(expr.result)
        return object_result if expr.result_key is not None else tuple_result

    # ----------------------------------------------------------- functions
    def _call(self, name: str, args: Sequence[Expr], *, expand: bool) -> Value:
        name = name.rsplit("::", 1)[-1]
        if name in {"try", "coalesce"}:
            return self._first_known(args, skip_empty=name == "coalesce")
        if name == "can":
            return not isinstance(self.evaluate(args[0]), Unknown) if args else False
        values = [self.evaluate(arg) for arg in args]
        if expand and values and isinstance(values[-1], list):
            values = [*values[:-1], *values[-1]]
        if name in {"file", "templatefile", "filebase64", "fileexists", "fileset"}:
            return self._file_function(name, values)
        function = _FUNCTIONS.get(name)
        if function is None:
            return Unknown(f"{name}()")
        if name in _RENDERING:  # string functions keep unknown parts as placeholders: format("%s.t", var.db)
            values = [render(v) if isinstance(v, Unknown) else v for v in values]
        elif any(isinstance(v, Unknown) for v in values):
            return Unknown(f"{name}()")
        return function(*values)

    def _first_known(self, args: Sequence[Expr], *, skip_empty: bool) -> Value:
        for arg in args:
            value = self.evaluate(arg)
            if not isinstance(value, Unknown) and not (skip_empty and value in ("", None)):
                return value
        return Unknown("coalesce()" if skip_empty else "try()")

    def _file_function(self, name: str, values: list[Value]) -> Value:
        if not values or not isinstance(values[0], str):
            return Unknown(f"{name}()")
        if name == "fileset":
            pattern = values[1] if len(values) > 1 and isinstance(values[1], str) else "*"
            return self._fileset(values[0], pattern)
        path = self.resolve_path(values[0])
        content = self.symbols.read(path) if path is not None else None
        if name == "fileexists":
            return content is not None
        if content is None:
            return Unknown(f"{name}()")
        if name == "filebase64":
            return base64.b64encode(content.encode()).decode()
        if name == "templatefile":
            variables = values[1] if len(values) > 1 and isinstance(values[1], dict) else {}
            scope = Evaluator(self.symbols, self.directory, variables)
            return render(scope.evaluate(parse_template(content)))
        return content

    def resolve_path(self, value: str) -> str | None:
        """A path as written in the module, relative to the repository root (``None`` outside it).

        ``${path.module}/x`` already starts with the module directory; other relative paths are tried against
        the module directory (where Terraform runs for a root module), then the repository root.
        """
        if not value or value.startswith(("/", "~")) or re.match(r"^[A-Za-z]:[\\/]", value):
            return None
        within = not self.directory or value == self.directory or value.startswith(f"{self.directory}/")
        candidates = [value] if within else [posixpath.join(self.directory, value), value]
        for candidate in candidates:
            normal = posixpath.normpath(candidate.replace("\\", "/"))
            if normal.startswith("../") or normal == "..":
                continue
            if self.symbols.read(normal) is not None:
                return normal
        return None

    def _fileset(self, directory: str, pattern: str) -> Value:
        """``fileset(path.module, "schemas/*.json")``: matching file names relative to ``directory``."""
        base = posixpath.normpath(directory.replace("\\", "/"))
        if base.startswith(("../", "/")) or base == "..":
            return []
        glob = _glob(pattern)
        return [name for name in self.symbols.files("" if base == "." else base) if glob.fullmatch(name)]


def _glob(pattern: str) -> re.Pattern[str]:
    """Terraform ``fileset`` patterns: ``*`` and ``?`` within a segment, ``**`` across, ``{a,b}``, ``[...]``."""
    out, index = [], 0
    while index < len(pattern):
        char = pattern[index]
        if pattern.startswith("**/", index):
            out.append("(?:.*/)?")
            index += 3
            continue
        if pattern.startswith("**", index):
            out.append(".*")
            index += 2
            continue
        if char == "*":
            out.append("[^/]*")
        elif char == "?":
            out.append("[^/]")
        elif char == "{" and "}" in pattern[index:]:
            end = pattern.index("}", index)
            out.append("(?:" + "|".join(re.escape(a) for a in pattern[index + 1 : end].split(",")) + ")")
            index = end
        elif char == "[" and "]" in pattern[index + 1 :]:
            end = pattern.index("]", index + 1)
            out.append("[" + pattern[index + 1 : end].replace("\\", "\\\\") + "]")
            index = end
        else:
            out.append(re.escape(char))
        index += 1
    return re.compile("".join(out))


def _iterate(collection: Value) -> Iterator[tuple[Value, Value]]:
    if isinstance(collection, dict):
        yield from collection.items()
    elif isinstance(collection, list):
        yield from enumerate(collection)


def _binary(operator: str, left: Value, right: Value, expr: Expr) -> Value:
    if operator in {"==", "!="}:
        if isinstance(left, Unknown) or isinstance(right, Unknown):
            return Unknown(_label(expr))
        return (left == right) is (operator == "==")
    if operator in {"&&", "||"}:
        if isinstance(left, bool) and isinstance(right, bool):
            return (left and right) if operator == "&&" else (left or right)
        if operator == "||" and (left is True or right is True):
            return True
        if operator == "&&" and (left is False or right is False):
            return False
        return Unknown(_label(expr))
    numbers = [v for v in (left, right) if isinstance(v, int | float) and not isinstance(v, bool)]
    if len(numbers) != 2:
        return Unknown(_label(expr))
    a, b = numbers
    match operator:
        case "+":
            return a + b
        case "-":
            return a - b
        case "*":
            return a * b
        case "/":
            return a / b
        case "%":
            return a % b
        case ">":
            return a > b
        case ">=":
            return a >= b
        case "<":
            return a < b
        case "<=":
            return a <= b
    return Unknown(_label(expr))


def _label(expr: Expr) -> str:
    """A short name for an expression whose value is unknown (``var.env``, ``lookup()``)."""
    match expr:
        case Variable(name):
            return name
        case GetAttr(target, name):
            return f"{_label(target)}.{name}"
        case Index(target, Literal(key)):
            return f"{_label(target)}.{key}"
        case Index(target, _) | Splat(target, _):
            return _label(target)
        case Call(name, _, _):
            return f"{name.rsplit('::', 1)[-1]}()"
    return "expr"


# ------------------------------------------------------------------ built-in functions


def _format(spec: Value, *args: Value) -> Value:
    if not isinstance(spec, str):
        return Unknown("format()")
    values = iter(args)

    def substitute(match: re.Match[str]) -> str:
        if match.group(0) == "%%":
            return "%"
        value = next(values, "")
        return json.dumps(value) if match.group(1) == "q" else render(value)

    return re.sub(r"%[-+# 0-9.]*([sdvqftbeEgGxX])|%%", substitute, spec)


def _replace(text: Value, search: Value, replacement: Value) -> Value:
    if not all(isinstance(v, str) for v in (text, search, replacement)):
        return Unknown("replace()")
    assert isinstance(text, str) and isinstance(search, str) and isinstance(replacement, str)
    if len(search) > 1 and search.startswith("/") and search.endswith("/"):
        return re.sub(search[1:-1], re.sub(r"\$\{?(\d+)\}?", r"\\\1", replacement), text)
    return text.replace(search, replacement)


def _merge(*maps: Value) -> Value:
    merged: dict[str, Value] = {}
    for item in maps:
        if isinstance(item, dict):
            merged.update(item)
    return merged


def _flatten(value: Value) -> Value:
    if not isinstance(value, list):
        return value
    out: list[Value] = []
    for item in value:
        flat = _flatten(item)
        out.extend(flat if isinstance(flat, list) else [flat])
    return out


def _lookup(mapping: Value, key: Value, default: Value = None) -> Value:
    if isinstance(mapping, dict) and isinstance(key, str):
        return mapping.get(key, default if default is not None else Unknown(f"lookup.{key}"))
    return Unknown("lookup()")


def _str(function: Callable[..., str]) -> Callable[..., Value]:
    def apply(*values: Value) -> Value:
        if not all(isinstance(v, str) for v in values):
            return Unknown(f"{function.__name__}()")
        return function(*values)

    return apply


def _decode(loader: Callable[[str], Any]) -> Callable[[Value], Value]:
    def apply(value: Value) -> Value:
        if not isinstance(value, str):
            return Unknown("decode()")
        try:
            return _plain(loader(value))
        except (ValueError, yaml.YAMLError):
            return Unknown("decode()")

    return apply


def _plain(value: object) -> Value:
    if isinstance(value, Mapping):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, list | tuple | set):
        return [_plain(v) for v in value]
    if value is None or isinstance(value, str | int | float | bool):
        return value
    return str(value)


def _range(*bounds: Value) -> Value:
    if not bounds or not all(isinstance(b, int) and not isinstance(b, bool) for b in bounds):
        return Unknown("range()")
    numbers: list[Value] = [*range(*(int(b) for b in bounds if isinstance(b, int)))]
    return numbers[:_MAX_INSTANCES]


def _split(separator: Value, value: Value) -> Value:
    if not isinstance(separator, str) or not isinstance(value, str):
        return Unknown("split()")
    parts: list[Value] = [*value.split(separator)]
    return parts


def _zipmap(names: Value, values: Value) -> Value:
    if not isinstance(names, list) or not isinstance(values, list):
        return Unknown("zipmap()")
    return dict(zip(map(render, names), values, strict=False))


def _distinct(value: Value) -> Value:
    if not isinstance(value, list):
        return value
    seen: list[Value] = []
    for item in value:
        if item not in seen:
            seen.append(item)
    return seen


_FUNCTIONS: Final[dict[str, Callable[..., Value]]] = {
    "jsonencode": lambda v: json.dumps(v, default=_json_default, ensure_ascii=False, separators=(",", ":")),
    "yamlencode": lambda v: yaml.safe_dump(json.loads(json.dumps(v, default=_json_default)), sort_keys=False),
    "jsondecode": _decode(json.loads),
    "yamldecode": _decode(yaml.safe_load),
    "format": _format,
    "lower": _str(str.lower),
    "upper": _str(str.upper),
    "title": _str(str.title),
    "trimspace": _str(str.strip),
    "trim": _str(lambda s, chars: s.strip(chars)),
    "trimprefix": _str(str.removeprefix),
    "trimsuffix": _str(str.removesuffix),
    "replace": _replace,
    "split": _split,
    "join": lambda sep, items: sep.join(render(i) for i in items) if isinstance(items, list) else Unknown("join()"),
    "concat": lambda *lists: [item for lst in lists if isinstance(lst, list) for item in lst],
    "merge": _merge,
    "flatten": _flatten,
    "lookup": _lookup,
    "element": lambda items, i: items[i % len(items)] if isinstance(items, list) and items else Unknown("element()"),
    "keys": lambda m: sorted(m) if isinstance(m, dict) else Unknown("keys()"),
    "values": lambda m: [m[k] for k in sorted(m)] if isinstance(m, dict) else Unknown("values()"),
    "length": lambda v: len(v) if isinstance(v, str | list | dict) else Unknown("length()"),
    "toset": _distinct,
    "distinct": _distinct,
    "tolist": lambda v: v,
    "tomap": lambda v: v,
    "tostring": render,
    "tonumber": lambda v: float(v) if isinstance(v, str) and "." in v else int(v) if isinstance(v, str) else v,
    "compact": lambda v: [i for i in v if i not in ("", None)] if isinstance(v, list) else v,
    "contains": lambda items, v: v in items if isinstance(items, list) else Unknown("contains()"),
    "coalescelist": lambda *lists: next((lst for lst in lists if isinstance(lst, list) and lst), []),
    "zipmap": _zipmap,
    "one": lambda v: (v[0] if v else None) if isinstance(v, list) and len(v) <= 1 else Unknown("one()"),
    "basename": _str(posixpath.basename),
    "dirname": _str(posixpath.dirname),
    "abspath": _str(lambda s: s),
    "pathexpand": _str(lambda s: s),
    "startswith": lambda s, p: s.startswith(p) if isinstance(s, str) and isinstance(p, str) else Unknown("x()"),
    "endswith": lambda s, p: s.endswith(p) if isinstance(s, str) and isinstance(p, str) else Unknown("x()"),
    "substr": lambda s, o, n: s[o : (o + n if n >= 0 else None)] if isinstance(s, str) else Unknown("substr()"),
    "reverse": lambda v: list(reversed(v)) if isinstance(v, list) else Unknown("reverse()"),
    "sort": lambda v: sorted(v, key=render) if isinstance(v, list) else Unknown("sort()"),
    "range": _range,
    "base64decode": _str(lambda s: base64.b64decode(s).decode("utf-8", "replace")),
    "base64encode": _str(lambda s: base64.b64encode(s.encode()).decode()),
    "sha256": _str(lambda s: hashlib.sha256(s.encode()).hexdigest()),
}
_RENDERING: Final = frozenset(
    {"format", "join", "lower", "upper", "title", "trimspace", "trim", "trimprefix", "trimsuffix", "replace",
     "tostring"}
)  # fmt: skip


# ------------------------------------------------------------------ module index


@dataclass(frozen=True, slots=True)
class _Declarations:
    """What the files of one module declare, unevaluated."""

    variables: dict[str, Expr | None]
    locals: dict[str, Expr]
    blocks: dict[str, Block]  # ``aws_s3_bucket.raw`` / ``data.aws_s3_bucket.raw``


class _ModuleEvaluation:
    """Evaluates module symbols on demand (memoised; cycles and missing symbols evaluate to unknown)."""

    def __init__(self, sources: Mapping[str, Sequence[tuple[str, str]]], reader: FileReader) -> None:
        self._sources = sources
        self._reader = reader
        self._declarations: dict[str, _Declarations | None] = {}
        self._values: dict[tuple[str, str], Value] = {}
        self._active: set[tuple[str, str]] = set()

    def read(self, path: str) -> str | None:
        return self._reader.read(path)

    def files(self, directory: str) -> tuple[str, ...]:
        return self._reader.files(directory)

    def symbol(self, directory: str, address: str) -> Value:
        key = (directory, address)
        if key in self._values:
            return self._values[key]
        if key in self._active:
            return Unknown(address)
        self._active.add(key)
        try:
            value = self._evaluate(directory, address)
        finally:
            self._active.discard(key)
        self._values[key] = value
        return value

    def _module(self, directory: str) -> _Declarations | None:
        """What the module declares - parsed the first time one of its symbols is asked for."""
        if directory not in self._declarations:
            files = self._sources.get(directory)
            self._declarations[directory] = _declare(files) if files is not None else None
        return self._declarations[directory]

    def _evaluate(self, directory: str, address: str) -> Value:
        declarations = self._module(directory)
        if declarations is None:
            return Unknown(address)
        evaluator = Evaluator(self, directory)
        kind, _, name = address.partition(".")
        if kind == "var":
            default = declarations.variables.get(name)
            return evaluator.evaluate(default) if default is not None else Unknown(address)
        if kind == "local":
            expr = declarations.locals.get(name)
            return evaluator.evaluate(expr) if expr is not None else Unknown(address)
        block = declarations.blocks.get(address)
        if block is None:
            return Unknown(address)
        instances = list(instances_of(block, evaluator))
        if not instances:
            return Unknown(address)
        attributes = [(key, Node(block.body, scope, address).value_tree()) for key, scope in instances]
        if "for_each" in block.body.attributes:
            return {render(key): value for key, value in attributes}
        if "count" in block.body.attributes:
            return [value for _, value in attributes]
        return attributes[0][1]


class FileReader:
    """Reads files below a repository root for ``file()`` / ``fileset()`` - bounded, never outside the root."""

    __slots__ = ("_files", "_listings", "root")

    def __init__(self, root: str) -> None:
        self.root = root
        self._files: dict[str, str | None] = {}
        self._listings: dict[str, tuple[str, ...]] = {}

    def read(self, path: str) -> str | None:
        if path not in self._files:
            self._files[path] = self._read(path)
        return self._files[path]

    def files(self, directory: str) -> tuple[str, ...]:
        """Files below ``directory`` (recursively), relative to it."""
        if directory not in self._listings:
            self._listings[directory] = self._list(directory)
        return self._listings[directory]

    def _inside(self, path: str) -> Path | None:
        if not self.root:
            return None
        root = Path(self.root).resolve()
        target = (root / path).resolve()
        return target if target.is_relative_to(root) else None

    def _read(self, path: str) -> str | None:
        target = self._inside(path)
        try:
            if target is None or not target.is_file() or target.stat().st_size > _MAX_FILE_BYTES:
                return None
            return target.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None

    def _list(self, directory: str) -> tuple[str, ...]:
        base = self._inside(directory or ".")
        if base is None or not base.is_dir():
            return ()
        names = sorted(p.relative_to(base).as_posix() for p in base.rglob("*") if p.is_file())
        return tuple(names[:_MAX_LISTING])


class TerraformIndex:
    """The Terraform modules of a repository and their symbols (picklable; shipped to worker processes).

    The index holds the modules' sources; a module is parsed and evaluated, once per process, when a symbol
    of it is first asked for - most modules of a large repository never are.
    """

    __slots__ = ("_evaluation", "_sources", "root")

    def __init__(self, root: str = "", sources: Mapping[str, Sequence[tuple[str, str]]] | None = None) -> None:
        self.root = root
        self._sources: dict[str, tuple[tuple[str, str], ...]] = {d: tuple(f) for d, f in (sources or {}).items()}
        self._evaluation = _ModuleEvaluation(self._sources, FileReader(root))

    @classmethod
    def build(cls, root: str | Path, files: Iterable[tuple[str, str]]) -> TerraformIndex:
        """Index ``(relative path, content)`` pairs of ``.tf`` and auto-loaded ``.tfvars`` files under ``root``."""
        modules: dict[str, list[tuple[str, str]]] = {}
        for path, content in files:
            if is_terraform_file(path):
                modules.setdefault(directory_of(path), []).append((path, content))
        return cls(str(root), {d: f for d, f in modules.items() if any(p.endswith(".tf") for p, _ in f)})

    def __len__(self) -> int:
        return len(self._sources)

    def __getstate__(self) -> tuple[str, dict[str, tuple[tuple[str, str], ...]]]:
        return self.root, self._sources

    def __setstate__(self, state: tuple[str, dict[str, tuple[tuple[str, str], ...]]]) -> None:
        self.root, self._sources = state
        self._evaluation = _ModuleEvaluation(self._sources, FileReader(self.root))

    def symbol(self, directory: str, address: str) -> Value:
        return self._evaluation.symbol(directory, address)

    def read(self, path: str) -> str | None:
        return self._evaluation.read(path)

    def files(self, directory: str) -> tuple[str, ...]:
        return self._evaluation.files(directory)


def _declare(files: Iterable[tuple[str, str]]) -> _Declarations:
    variables: dict[str, Expr | None] = {}
    local_values: dict[str, Expr] = {}
    blocks: dict[str, Block] = {}
    tfvars: list[Body] = []
    for path, content in files:
        body = parse(content)
        if not path.endswith(".tf"):
            tfvars.append(body)
            continue
        for block in body.blocks:
            if block.type == "variable" and block.labels:
                default = block.body.attributes.get("default")
                variables[block.labels[0]] = default.expr if default else None
            elif block.type == "locals":
                local_values.update({name: a.expr for name, a in block.body.attributes.items()})
            elif block.type == "resource" and len(block.labels) >= 2:
                blocks[f"{block.labels[0]}.{block.labels[1]}"] = block
            elif block.type == "data" and len(block.labels) >= 2:
                blocks[f"data.{block.labels[0]}.{block.labels[1]}"] = block
    for body in tfvars:  # terraform.tfvars / *.auto.tfvars override defaults
        variables.update({name: a.expr for name, a in body.attributes.items()})
    return _Declarations(variables, local_values, blocks)


# ------------------------------------------------------------------ resources


def is_terraform_file(path: str) -> bool:
    """A ``.tf`` file, or variables Terraform loads automatically (``terraform.tfvars``, ``*.auto.tfvars``)."""
    pure = PurePosixPath(path)
    return pure.suffix == ".tf" or _AUTO_VARS.search(pure.name) is not None


def directory_of(path: str) -> str:
    parent = PurePosixPath(path).parent
    return "" if str(parent) == "." else parent.as_posix()


def instances_of(block: Block, evaluator: Evaluator) -> Iterator[tuple[Value, Evaluator]]:
    """One evaluator per instance of a resource: ``for_each`` binds ``each``, ``count`` binds ``count``.

    A collection that is unknown or empty - ``for_each = var.tables`` with a ``{}`` default, ``count = 0`` -
    yields one instance with unknown bindings: the caller of the module decides, and the resource is declared.
    """
    for_each = block.body.attributes.get("for_each")
    if for_each is not None:
        collection = evaluator.evaluate(for_each.expr)
        items: list[tuple[Value, Value]] = []
        if isinstance(collection, dict):
            items = list(collection.items())
        elif isinstance(collection, list):
            items = [(render(item), item) for item in collection]
        if not items:
            unknown: dict[str, Value] = {"key": Unknown("each.key"), "value": Unknown("each.value")}
            yield Unknown("each.key"), evaluator.bind(each=unknown)
            return
        for key, value in items[:_MAX_INSTANCES]:
            yield key, evaluator.bind(each={"key": key, "value": value})
        return
    count = block.body.attributes.get("count")
    if count is not None:
        number = evaluator.evaluate(count.expr)
        if isinstance(number, int) and not isinstance(number, bool) and number > 0:
            for index in range(min(number, _MAX_INSTANCES)):
                yield index, evaluator.bind(count={"index": index})
            return
        yield Unknown("count.index"), evaluator.bind(count={"index": Unknown("count.index")})
        return
    yield None, evaluator


class Node:
    """A body (resource, nested or dynamic block) with the evaluator of its instance."""

    __slots__ = ("address", "body", "evaluator", "line")

    def __init__(self, body: Body, evaluator: Evaluator, address: str = "", line: int = 0) -> None:
        self.body = body
        self.evaluator = evaluator
        self.address = address
        self.line = line

    def attribute(self, name: str) -> Attribute | None:
        return self.body.attributes.get(name)

    def value(self, name: str) -> Value:
        attribute = self.body.attributes.get(name)
        return self.evaluator.evaluate(attribute.expr) if attribute is not None else None

    def referenced(self, name: str) -> tuple[str, dict[str, Value]] | None:
        """The resource an attribute points at (``aws_dms_endpoint.src.endpoint_arn``): its type and arguments.

        Provider-computed attributes (ARNs, ids) are unknown, but the resource they belong to is not.
        """
        attribute = self.body.attributes.get(name)
        if attribute is None or not isinstance(attribute.expr, GetAttr):
            return None
        target = self.evaluator.evaluate(attribute.expr.target)
        if not isinstance(target, dict):
            return None
        parts = _label(attribute.expr.target).split(".")
        return (parts[1] if parts[0] == "data" and len(parts) > 1 else parts[0]), target

    def text(self, name: str) -> str:
        """An attribute as text (``""`` when absent)."""
        attribute = self.body.attributes.get(name)
        return self.evaluator.text(attribute.expr) if attribute is not None else ""

    def source_line(self, name: str) -> tuple[int, bool]:
        """Where an attribute's text starts in this file, and whether lines inside it map 1:1 onto the file."""
        attribute = self.body.attributes.get(name)
        if attribute is None:
            return self.line, False
        if isinstance(attribute.expr, Template) and attribute.expr.line:
            return attribute.expr.line, True
        if isinstance(attribute.expr, Literal):
            return attribute.line, True
        return attribute.line, False

    def blocks(self, kind: str) -> list[Node]:
        """Nested blocks of a type, ``dynamic "<kind>"`` blocks expanded."""
        nodes = [Node(b.body, self.evaluator, self.address, b.line) for b in self.body.blocks_of(kind)]
        for dynamic in self.body.blocks_of("dynamic"):
            if dynamic.labels[:1] != (kind,):
                continue
            iterator = dynamic.body.attributes.get("iterator")
            name = iterator.expr.name if iterator and isinstance(iterator.expr, Variable) else kind
            for_each = dynamic.body.attributes.get("for_each")
            collection = self.evaluator.evaluate(for_each.expr) if for_each else None
            for content in dynamic.body.blocks_of("content"):
                for key, value in _iterate(collection):
                    scope = self.evaluator.bind(**{name: {"key": key, "value": value}})
                    nodes.append(Node(content.body, scope, self.address, content.line))
        return nodes

    def block(self, kind: str) -> Node | None:
        found = self.blocks(kind)
        return found[0] if found else None

    def value_tree(self) -> dict[str, Value]:
        """Every argument and nested block (as lists of objects): what references to this resource see."""
        tree: dict[str, Value] = {
            name: self.evaluator.evaluate(a.expr) for name, a in self.body.attributes.items()
            if name not in {"for_each", "count", "provider", "depends_on", "lifecycle"}
        }  # fmt: skip
        for kind in dict.fromkeys(b.type if b.type != "dynamic" else (b.labels[:1] or ("",))[0]
                                  for b in self.body.blocks):  # fmt: skip
            if kind and kind not in tree and kind != "lifecycle":
                tree[kind] = [node.value_tree() for node in self.blocks(kind)]
        return tree


@dataclass(frozen=True, slots=True)
class Resource:
    """One instance of a ``resource`` / ``data`` block of a file."""

    mode: str
    type: str
    name: str
    key: Value
    node: Node

    @property
    def address(self) -> str:
        base = f"{self.type}.{self.name}" if self.mode == "resource" else f"data.{self.type}.{self.name}"
        if self.key is None:
            return base
        return f"{base}[{json.dumps(self.key) if isinstance(self.key, str) else render(self.key)}]"

    @property
    def line(self) -> int:
        return self.node.line


def resources(body: Body, evaluator: Evaluator, types: Container[str] | None = None) -> Iterator[Resource]:
    """Every instance of the resources and data sources declared in ``body`` (of ``types``, when given)."""
    for block in body.blocks:
        if block.type not in {"resource", "data"} or len(block.labels) < 2:
            continue
        kind, name = block.labels[0], block.labels[1]
        if types is not None and kind not in types:
            continue
        address = f"{kind}.{name}" if block.type == "resource" else f"data.{kind}.{name}"
        for key, scope in instances_of(block, evaluator):
            yield Resource(block.type, kind, name, key, Node(block.body, scope, address, block.line))
