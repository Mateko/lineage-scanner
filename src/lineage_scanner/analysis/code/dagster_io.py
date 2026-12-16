"""Where Dagster stores assets: the IO managers bound in the code locations of a repository.

Dagster hands the value an asset returns to the IO manager its ``io_manager_key`` names (``io_manager`` by default)
among the resources of its code location, and loads it from there for every asset that takes it as a parameter.
Dagster's IO managers and those of its integrations derive the place from their configuration and the asset key
(verified against dagster 1.13 and the integrations 0.29):

* ``UPathIOManager`` s - filesystem, S3, GCS and ADLS2 pickles, Polars Parquet / Delta, project subclasses:
  ``<base>/<key parts><extension>``, the base being e.g. ``s3://<s3_bucket>/<s3_prefix = "dagster">``;
* ``DbIOManager`` s - Snowflake, BigQuery, DuckDB, Delta Lake, Iceberg: the table ``key[-1]`` in the schema
  ``metadata["schema"]``, else the manager's ``schema`` (BigQuery ``dataset``, Iceberg ``namespace``), else
  ``key[-2]``, else ``public``.

:class:`DagsterIndex` is a repository fact. It evaluates the ``resources`` of ``Definitions(...)`` and
``with_resources(...)`` in every Python file that mentions Dagster - with module constants and names imported from
other project modules; a choice the environment makes (``RESOURCES[os.getenv("ENV", "local")]``, ``a if prod else
b``) yields every option, entries of a dictionary labelled by their keys as deployments - and the outputs of every
asset. A code location covers the directory of the file that binds the resources and the project modules that file
imports; for each resource key an asset takes the nearest binding, a file importing the asset's module before the
directories above it. Test files bind nothing. IO managers with a ``handle_output`` of their own (project classes,
whatever they are called) write where their code says, and the implicit default IO manager (``$DAGSTER_HOME/storage``
in open-source deployments) depends on the deployment: neither is assumed, such assets stay ``dagster://<key>``.
"""

from __future__ import annotations

import ast
import itertools
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from pathlib import PurePosixPath
from typing import Final, Protocol

from lineage_scanner.analysis.code.dagster import NAMESPACE, AssetOutput, asset_outputs
from lineage_scanner.analysis.code.modules import ModuleIndex, module_name, resolve_relative
from lineage_scanner.analysis.code.orchestration import AssetRef, Dag, dotted_name, keyword, string
from lineage_scanner.domain.cloud import cloud_dataset
from lineage_scanner.domain.models import Dataset, DatasetKind
from lineage_scanner.domain.naming import DatasetResolver

_MAX_DEPTH: Final = 12
_MAX_OPTIONS: Final = 16
_MAX_LABEL: Final = 60
_FIELD: Final = re.compile(r"\{([\w.]+)\}")
_TEST_NAME: Final = re.compile(r"^(?:test_.*|.*_test|conftest)\.py$")
_TEST_DIRS: Final = frozenset({"test", "tests", "testing"})
_RESOLVER: Final = DatasetResolver()

type Reader = Callable[[str], str | None]


@dataclass(frozen=True, slots=True)
class AssetStorage:
    """Where an IO manager stores an asset: the dataset, the manager's class or factory, its resource key.

    ``variants`` are the deployments it is stored there in, when the environment selects the resources
    (``RESOURCES[os.getenv("ENV")]``: the keys ``prod``, ``local``); empty means every one.
    """

    dataset: Dataset
    manager: str
    resource: str
    variants: tuple[str, ...] = ()


class DagsterStorage(Protocol):
    """What extraction asks of the index: where the asset ``key`` - as referenced from ``path`` - is stored."""

    def storage(self, key: str, path: str) -> tuple[AssetStorage, ...]: ...


# ------------------------------------------------------------------ IO managers
@dataclass(frozen=True, slots=True)
class _PathManager:
    """A ``UPathIOManager``: ``<base>/<key parts><extension>``; ``base`` is a template of configuration fields."""

    base: str
    defaults: tuple[tuple[str, str], ...] = ()
    extension: str = ""
    required: str = ""
    """A field without which the base is not known (a project subclass constructed without ``base_path``)."""

    def dataset(self, config: Mapping[str, object], key: list[str], schema: str) -> Dataset | None:
        del schema  # file managers ignore the metadata schema
        if self.required and self.required not in config:
            return None
        base = _template(self.base, config, dict(self.defaults))
        return _RESOLVER.resolve(_join(base, *key) + self.extension, DatasetKind.FILE)


@dataclass(frozen=True, slots=True)
class _TableManager:
    """A ``DbIOManager``: table ``key[-1]`` in ``database`` and the schema of the metadata / config / key prefix.

    ``path`` is the template of a table stored as files (Delta Lake: ``{root_uri}/{schema}/{table}``).
    """

    system: str
    database: str = ""
    schema: str = "schema"
    path: str = ""

    def dataset(self, config: Mapping[str, object], key: list[str], schema: str) -> Dataset | None:
        table = key[-1]
        schema = schema or _text(config.get(self.schema)) or (key[-2] if len(key) > 1 else "") or "public"
        if self.path:
            located = _template(self.path, {**config, "schema": schema, "table": table}, {})
            return _RESOLVER.resolve(located, DatasetKind.FILE)
        database = _text(config.get(self.database)) if self.database else ""
        name = ".".join(part for part in (database, schema, table) if part)
        if self.system in {"snowflake", "bigquery"}:
            return cloud_dataset(self.system, name, DatasetKind.TABLE)
        return Dataset(self.system, f"{schema}.{table}", DatasetKind.TABLE)


type _Manager = _PathManager | _TableManager

_FILESYSTEM: Final = _PathManager("{base_dir}", (("base_dir", "${DAGSTER_HOME}/storage"),))
_SNOWFLAKE: Final = ("SnowflakeIOManager", "SnowflakePandasIOManager", "SnowflakePySparkIOManager",
                     "SnowflakePolarsIOManager", "snowflake_pandas_io_manager", "snowflake_pyspark_io_manager",
                     "snowflake_polars_io_manager", "build_snowflake_io_manager")  # fmt: skip
_BIGQUERY: Final = ("BigQueryIOManager", "BigQueryPandasIOManager", "BigQueryPySparkIOManager",
                    "PolarsBigQueryIOManager", "bigquery_pandas_io_manager", "bigquery_pyspark_io_manager",
                    "build_bigquery_io_manager")  # fmt: skip
_DUCKDB: Final = ("DuckDBIOManager", "DuckDBPandasIOManager", "DuckDBPySparkIOManager", "DuckDBPolarsIOManager",
                  "duckdb_pandas_io_manager", "duckdb_pyspark_io_manager", "duckdb_polars_io_manager",
                  "build_duckdb_io_manager")  # fmt: skip
_DELTA: Final = ("DeltaLakeIOManager", "DeltaLakePandasIOManager", "DeltaLakePyarrowIOManager",
                 "DeltaLakePolarsIOManager")  # fmt: skip
_ICEBERG: Final = ("IcebergIOManager", "PyArrowIcebergIOManager", "PandasIcebergIOManager", "PolarsIcebergIOManager",
                   "DaftIcebergIOManager", "SparkIcebergIOManager")  # fmt: skip
_MANAGERS: Final[dict[str, _Manager]] = {
    **dict.fromkeys(("FilesystemIOManager", "fs_io_manager"), _FILESYSTEM),
    **dict.fromkeys(
        ("S3PickleIOManager", "ConfigurablePickledObjectS3IOManager", "s3_pickle_io_manager"),
        _PathManager("s3://{s3_bucket}/{s3_prefix}", (("s3_prefix", "dagster"),)),
    ),
    **dict.fromkeys(
        ("GCSPickleIOManager", "ConfigurablePickledObjectGCSIOManager", "gcs_pickle_io_manager"),
        _PathManager("gs://{gcs_bucket}/{gcs_prefix}", (("gcs_prefix", "dagster"),)),
    ),
    **dict.fromkeys(
        ("ADLS2PickleIOManager", "ConfigurablePickledObjectADLS2IOManager", "adls2_pickle_io_manager"),
        _PathManager(
            "abfss://{adls2_file_system}@{adls2.storage_account}.dfs.core.windows.net/{adls2_prefix}",
            (("adls2_prefix", "dagster"),),
        ),
    ),
    "PolarsParquetIOManager": replace(_FILESYSTEM, extension=".parquet"),
    "PolarsDeltaIOManager": replace(_FILESYSTEM, extension=".delta"),
    "UPathIOManager": _PathManager("{base_path}", required="base_path"),
    **dict.fromkeys(_SNOWFLAKE, _TableManager("snowflake", "database")),
    **dict.fromkeys(_BIGQUERY, _TableManager("bigquery", "project", "dataset")),
    **dict.fromkeys(_DUCKDB, _TableManager("duckdb", "database")),
    **dict.fromkeys(_DELTA, _TableManager("delta", path="{root_uri}/{schema}/{table}")),
    **dict.fromkeys(_ICEBERG, _TableManager("iceberg", "name", "namespace")),
}


# ------------------------------------------------------------------ values
@dataclass(frozen=True, slots=True)
class _Unknown:
    """A value not known statically; ``label`` stands for it in names (``{settings.bucket}``)."""

    label: str


@dataclass(frozen=True, slots=True)
class _Env:
    """A value the environment sets: named by its default (else ``${NAME}``); as a selector, every option."""

    name: str
    default: object = None


type _Variant = tuple[str, object]
"""An option and its label: the key of the entry an environment value selects (``prod``), else ``""``."""


@dataclass(frozen=True, slots=True)
class _Choice:
    """Alternatives, labelled when an environment value selects them from a dictionary."""

    options: tuple[_Variant, ...]


@dataclass(frozen=True, slots=True)
class _Instance:
    """A resource built by a call (``S3PickleIOManager(s3_bucket=...)``, ``fs_io_manager.configured({...})``).

    ``manager`` names its storage; ``None`` for other resources and IO managers with their own ``handle_output``.
    """

    callee: str
    manager: _Manager | None = None
    config: Mapping[str, object] = field(default_factory=dict)


def _text(value: object) -> str:
    """The text of a value in a name: placeholders for what is unknown, ``""`` for what is not text."""
    if isinstance(value, str):
        return value
    if isinstance(value, int | float) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, _Unknown):
        return value.label
    if isinstance(value, _Env):
        return _text(value.default) if value.default is not None else "${" + value.name + "}"
    if isinstance(value, _Choice) and value.options:
        return _text(value.options[0][1])
    return ""


def _variants(value: object) -> list[_Variant]:
    """``value`` with its choices expanded - in resource configurations too - and labelled (``_MAX_OPTIONS``)."""
    if isinstance(value, _Choice):
        nested = ((_joined(label, inner), v) for label, option in value.options for inner, v in _variants(option))
        return list(itertools.islice(nested, _MAX_OPTIONS))
    if isinstance(value, _Instance) and any(isinstance(v, _Choice) for v in value.config.values()):
        names = list(value.config)
        combinations = itertools.islice(itertools.product(*(_variants(value.config[n]) for n in names)), _MAX_OPTIONS)
        return [
            (
                _joined(*(label for label, _ in combo)),
                replace(value, config=dict(zip(names, (v for _, v in combo), strict=True))),
            )
            for combo in combinations
        ]
    return [("", value)]


def _choice(variants: Iterable[_Variant]) -> object:
    """The value, or the choice between distinct variants (nested choices flattened, their labels joined)."""
    distinct: list[_Variant] = []
    for label, value in variants:
        for inner, option in value.options if isinstance(value, _Choice) else (("", value),):
            if (variant := (_joined(label, inner), option)) not in distinct:
                distinct.append(variant)
    return distinct[0][1] if len(distinct) == 1 else _Choice(tuple(distinct[:_MAX_OPTIONS]))


def _either(*values: object) -> object:
    return _choice(("", value) for value in values)


def _joined(*labels: str) -> str:
    return "/".join(label for label in labels if label)


def _configured(base: object, config: object) -> object:
    """``base.configured(config)``: the configuration merged into a resource instance."""
    if isinstance(base, _Instance) and isinstance(config, dict):
        return replace(base, config={**base.config, **config})
    return base


def _template(template: str, config: Mapping[str, object], defaults: Mapping[str, str]) -> str:
    def field_value(match: re.Match[str]) -> str:
        name, _, attribute = match.group(1).partition(".")
        value = config.get(name)
        if attribute:
            value = value.config.get(attribute) if isinstance(value, _Instance) else None
        text = _text(value) if value is not None else defaults.get(name)
        return text if text is not None else "{" + match.group(1) + "}"

    return _FIELD.sub(field_value, template)


def _join(base: str, *parts: str) -> str:
    scheme, separator, rest = base.partition("://")
    if not separator:
        scheme, rest = "", base
    joined = "/".join(p.strip("/") for p in (rest, *parts) if p.strip("/"))
    if rest.startswith("/"):
        joined = "/" + joined
    return f"{scheme}://{joined}" if separator else joined


def _label(node: ast.AST) -> str:
    try:
        text = ast.unparse(node)
    except (ValueError, RecursionError):
        text = "?"
    text = text.replace("{", "").replace("}", "")
    return "{" + (text if len(text) <= _MAX_LABEL else text[: _MAX_LABEL - 1] + "…") + "}"


# ------------------------------------------------------------------ modules and evaluation
class _Module:
    """One Python file: its top-level bindings, imports and classes."""

    def __init__(self, path: str, tree: ast.Module, *, binds: bool = True) -> None:
        self.path = path
        self.name = module_name(path)
        self.tree = tree
        self.binds = binds
        """Whether it may bind resources (mentions ``Definitions`` / ``with_resources``)."""
        self.bindings: dict[str, ast.expr] = {}
        self.imports: dict[str, str] = {}
        self.classes: dict[str, ast.ClassDef] = {}
        is_package = PurePosixPath(path).name == "__init__.py"
        for node in tree.body:
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        self.bindings[target.id] = node.value
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
                self.bindings[node.target.id] = node.value
            elif isinstance(node, ast.ClassDef):
                self.classes[node.name] = node
            elif isinstance(node, ast.Import):
                for alias in node.names:  # ``import a.b`` binds ``a``, ``import a.b as c`` binds ``a.b``
                    bound = alias.name if alias.asname else alias.name.split(".")[0]
                    self.imports[alias.asname or bound] = bound
            elif isinstance(node, ast.ImportFrom):
                base = (
                    resolve_relative(self.name, node.level, node.module, is_package=is_package)
                    if node.level
                    else node.module
                )
                for alias in node.names:
                    if base and alias.name != "*":
                        self.imports[alias.asname or alias.name] = f"{base}.{alias.name}"

    @property
    def directory(self) -> str:
        parent = PurePosixPath(self.path).parent.as_posix()
        return "" if parent == "." else parent

    @property
    def is_test(self) -> bool:
        pure = PurePosixPath(self.path)
        return bool(_TEST_NAME.match(pure.name)) or any(part in _TEST_DIRS for part in pure.parts[:-1])


class _Evaluator:
    """Statically known values of resource expressions, across the project's modules.

    A callee is looked up where Python finds it: a class of the project (defined in the module, or imported from a
    project module) names storage as its nearest known base does - or not at all, an IO manager of its own -
    whatever it is called; any other name is one of Dagster's.
    """

    def __init__(self, modules: Callable[[str], _Module | None], index: ModuleIndex) -> None:
        self._module = modules
        self._index = index
        self._classes: dict[tuple[str, str], _Manager | None] = {}

    def value(self, node: ast.expr | None, module: _Module, depth: int = 0) -> object:
        if node is None:
            return None
        if depth > _MAX_DEPTH:
            return _Unknown(_label(node))
        deeper = depth + 1
        match node:
            case ast.Constant(value=value):
                return value
            case ast.JoinedStr(values=parts):
                return "".join(
                    _text(self.value(p.value, module, deeper)) if isinstance(p, ast.FormattedValue)
                    else _text(self.value(p, module, deeper))
                    for p in parts
                )  # fmt: skip
            case ast.BinOp(left=left, op=ast.Add(), right=right):
                a, b = self.value(left, module, deeper), self.value(right, module, deeper)
                if isinstance(a, dict | list) or isinstance(b, dict | list):
                    return _Unknown(_label(node))
                return _text(a) + _text(b)
            case ast.Name(id=name):
                return self._name(name, module, deeper)
            case ast.Attribute(value=ast.Name(id=owner), attr=attr) if imported := self._imported(owner, module):
                return self._name(attr, imported, deeper)  # ``settings.BUCKET`` of a project module
            case ast.Attribute(attr=attr) if attr in _MANAGERS:
                return _Instance(attr, _MANAGERS[attr])
            case ast.Call():
                return self._call(node, module, deeper)
            case ast.Dict():
                return self._dict(node, module, deeper)
            case ast.List(elts=items) | ast.Tuple(elts=items):
                return [self.value(item, module, deeper) for item in items]
            case ast.Subscript(value=container, slice=key):
                return self._subscript(node, container, key, module, deeper)
            case ast.IfExp(body=body, orelse=orelse):
                return _either(self.value(body, module, deeper), self.value(orelse, module, deeper))
            case ast.BoolOp(op=ast.Or(), values=[first, *rest]):
                found = self.value(first, module, deeper)
                if isinstance(found, _Env) and found.default is None and rest:
                    return _Env(found.name, self.value(rest[0], module, deeper))
                return found
        return _Unknown(_label(node))

    def _name(self, name: str, module: _Module, depth: int) -> object:
        if name in module.bindings:
            return self.value(module.bindings[name], module, depth)
        if name in module.imports:
            qualified = module.imports[name]
            owner, _, attribute = qualified.rpartition(".")
            target = self._index.resolve_module(owner, module.name) if owner else None
            imported = self._module(target) if target else None
            if imported is not None and attribute and depth <= _MAX_DEPTH:
                return self._name(attribute, imported, depth + 1)
            name = attribute or qualified
        return _Instance(name, _MANAGERS[name]) if name in _MANAGERS else _Unknown("{" + name + "}")

    def _imported(self, name: str, module: _Module) -> _Module | None:
        """The project module ``name`` is imported as (``from proj import settings``), if parsed."""
        if name in module.bindings or name not in module.imports:
            return None
        target = self._index.resolve_module(module.imports[name], module.name)
        return self._module(target) if target else None

    def _call(self, node: ast.Call, module: _Module, depth: int) -> object:
        func = node.func
        callee = dotted_name(func)
        last = callee.rsplit(".", 1)[-1]
        first = node.args[0] if node.args else None
        if isinstance(func, ast.Attribute) and last in {"configured", "configure_at_launch"}:
            config = self.value(first, module, depth) if last == "configured" else None
            bases = _variants(self.value(func.value, module, depth))
            return _choice((label, _configured(base, config)) for label, base in bases)
        if last == "getenv" or callee.endswith("environ.get"):
            default = node.args[1] if len(node.args) > 1 else keyword(node, "default")
            return _Env(string(first) or "?", self.value(default, module, depth) if default is not None else None)
        if last == "EnvVar" or callee.rsplit(".", 2)[-2:-1] == ["EnvVar"]:
            return _Env(string(first) or "?")
        if last in {"UPath", "Path", "PurePath", "PurePosixPath", "str"}:
            return _join(*(_text(self.value(a, module, depth)) for a in node.args)) if node.args else ""
        if last == "dict":
            return self._keywords(node, module, depth)
        if (resource := self._resource_class(func, module)) is not None:  # IO managers, resources they configure
            return _Instance(resource[0], resource[1], self._keywords(node, module, depth))
        return _Unknown(_label(node))

    def _resource_class(self, func: ast.expr, module: _Module, depth: int = 0) -> tuple[str, _Manager | None] | None:
        """The class a callee names and how it stores assets; ``None`` if it is not a resource class."""
        name = func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else ""
        owner = self._class_owner(func, module, depth)
        if owner is not None:
            return owner[1], self._class(*owner, depth)
        if name in _MANAGERS:
            return name, _MANAGERS[name]
        return (name, None) if name.endswith(("Resource", "IOManager")) else None

    def _class_owner(self, func: ast.expr, module: _Module, depth: int) -> tuple[_Module, str] | None:
        """The project module defining the class ``func`` names, and its name there (imports, re-exports)."""
        if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
            imported = self._imported(func.value.id, module)
            return (imported, func.attr) if imported is not None and func.attr in imported.classes else None
        if not isinstance(func, ast.Name) or depth > _MAX_DEPTH:
            return None
        if func.id in module.classes:
            return module, func.id
        if func.id in module.bindings or func.id not in module.imports:
            return None
        owner, _, attribute = module.imports[func.id].rpartition(".")
        target = self._index.resolve_module(owner, module.name) if owner else None
        imported = self._module(target) if target else None
        return self._class_owner(ast.Name(attribute), imported, depth + 1) if imported is not None else None

    def _class(self, module: _Module, name: str, depth: int) -> _Manager | None:
        """A project class: the storage of its first known base (with its own ``extension``), else ``None``."""
        key = (module.name, name)
        if key not in self._classes:
            self._classes[key] = None  # cycles and depth end here
            node = module.classes[name]
            for base in node.bases:
                found = self._resource_class(base, module, depth + 1) if depth <= _MAX_DEPTH else None
                if found is not None and found[1] is not None:
                    manager = found[1]
                    extension = _class_string(node, "extension")
                    if isinstance(manager, _PathManager) and extension:
                        manager = replace(manager, extension=extension)
                    self._classes[key] = manager
                    break
        return self._classes[key]

    def _keywords(self, node: ast.Call, module: _Module, depth: int) -> dict[str, object]:
        """Keyword arguments, ``**mapping`` included."""
        found: dict[str, object] = {}
        for item in node.keywords:
            value = self.value(item.value, module, depth)
            if item.arg:
                found[item.arg] = value
            elif isinstance(value, dict):
                found.update(value)
        return found

    def _dict(self, node: ast.Dict, module: _Module, depth: int) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, item in zip(node.keys, node.values, strict=True):
            if key is None:  # {**common, ...}: the keys of every option, a choice where they differ
                options = _variants(self.value(item, module, depth))
                expanded = [(label, option) for label, option in options if isinstance(option, dict)]
                for name in dict.fromkeys(k for _, option in expanded for k in option):
                    result[name] = _choice((label, option[name]) for label, option in expanded if name in option)
            elif isinstance(name := self.value(key, module, depth), str):
                result[name] = self.value(item, module, depth)
        return result

    def _subscript(
        self, node: ast.Subscript, container: ast.expr, key: ast.expr, module: _Module, depth: int
    ) -> object:
        if dotted_name(container) in {"os.environ", "environ"}:
            return _Env(string(key) or "?")
        selector = self.value(key, module, depth)
        found: list[_Variant] = []
        for label, option in _variants(self.value(container, module, depth)):
            if isinstance(option, dict):
                if isinstance(selector, str):
                    found.extend([(label, option[selector])] if selector in option else [])
                else:  # chosen by the environment / at runtime: every entry, labelled by its key
                    found.extend((_joined(label, str(k)), v) for k, v in option.items())
            elif isinstance(option, list) and isinstance(selector, int) and -len(option) <= selector < len(option):
                found.append((label, option[selector]))
        return _choice(found) if found else _Unknown(_label(node))


# ------------------------------------------------------------------ code locations
@dataclass(frozen=True, slots=True)
class _Binding:
    """The resources one file binds (``Definitions`` / ``with_resources``) and the code it covers."""

    path: str
    directory: str
    imports: frozenset[str]
    resources: Mapping[str, tuple[_Variant, ...]]

    def imports_module(self, module: str) -> bool:
        return any(module == m or module.startswith(f"{m}.") for m in self.imports)

    def above(self, directory: str) -> bool:
        return not self.directory or directory == self.directory or directory.startswith(f"{self.directory}/")


def _resource_arguments(tree: ast.Module) -> Iterator[ast.expr]:
    """The ``resources`` of every ``Definitions(...)`` and ``resource_defs`` of ``with_resources(...)``."""
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        callee = dotted_name(node.func).rsplit(".", 1)[-1]
        if callee == "Definitions":
            found = keyword(node, "resources") or (node.args[4] if len(node.args) > 4 else None)
        elif callee == "with_resources":
            found = keyword(node, "resource_defs") or (node.args[1] if len(node.args) > 1 else None)
        else:
            continue
        if found is not None:
            yield found


# ------------------------------------------------------------------ the index
class DagsterIndex:
    """Storage of every asset key defined in the repository (picklable; shipped to worker processes)."""

    __slots__ = ("_assets",)

    def __init__(self, assets: Mapping[str, tuple[tuple[str, tuple[AssetStorage, ...]], ...]]) -> None:
        self._assets = dict(assets)

    def __getstate__(self) -> dict[str, tuple[tuple[str, tuple[AssetStorage, ...]], ...]]:
        return self._assets

    def __setstate__(self, state: dict[str, tuple[tuple[str, tuple[AssetStorage, ...]], ...]]) -> None:
        self._assets = state

    def __len__(self) -> int:
        return len(self._assets)

    @classmethod
    def build(
        cls, sources: Iterable[tuple[str, str]], python_paths: Iterable[str] = (), read: Reader | None = None
    ) -> DagsterIndex | None:
        """Index ``sources`` (files mentioning Dagster); other project modules are read on demand by ``read``."""
        return _Builder(sources, python_paths, read).build()

    def storage(self, key: str, path: str) -> tuple[AssetStorage, ...]:
        """Where ``key`` is stored: its definition's storage, the definition closest to ``path`` if several."""
        entries = self._assets.get(key, ())
        if len(entries) <= 1:
            return entries[0][1] if entries else ()
        scored = sorted(((_shared(path, defined), storage) for defined, storage in entries), key=lambda e: -e[0])
        best = [storage for score, storage in scored if score == scored[0][0]]
        return best[0] if all(storage == best[0] for storage in best) else ()


class _Builder:
    def __init__(self, sources: Iterable[tuple[str, str]], python_paths: Iterable[str], read: Reader | None) -> None:
        self._modules: dict[str, _Module | None] = {}
        self._paths = {module_name(p): p for p in python_paths}
        self._read = read
        for path, text in sources:
            self._paths.setdefault(module_name(path), path)
            self._modules[module_name(path)] = _parse(path, text)
        self._index = ModuleIndex(self._paths)
        self._evaluator = _Evaluator(self._module, self._index)

    def _module(self, name: str) -> _Module | None:
        if name not in self._modules:
            path = self._paths.get(name)
            text = self._read(path) if path and self._read else None
            self._modules[name] = _parse(path, text) if path and text is not None else None
        return self._modules[name]

    def build(self) -> DagsterIndex | None:
        sources = [m for m in self._modules.values() if m is not None]
        bindings = [b for m in sources if not m.is_test and (b := self._binding(m)) is not None]
        assets: dict[str, list[tuple[str, tuple[AssetStorage, ...]]]] = defaultdict(list)
        for module in sources:
            for output in asset_outputs(module.tree):
                storage = self._storage(output, module, bindings) if output.stored else ()
                assets[output.key].append((module.path, storage))
        return DagsterIndex({key: tuple(entries) for key, entries in assets.items()}) if assets else None

    def _binding(self, module: _Module) -> _Binding | None:
        resources: dict[str, list[_Variant]] = defaultdict(list)
        for argument in _resource_arguments(module.tree) if module.binds else ():
            for label, option in _variants(self._evaluator.value(argument, module)):
                for key, value in option.items() if isinstance(option, dict) else ():
                    for inner, candidate in _variants(value):
                        if (variant := (_joined(label, inner), candidate)) not in resources[key]:
                            resources[key].append(variant)
        if not resources:
            return None
        imports = frozenset(m for q in module.imports.values() if (m := self._project_module(q, module)) is not None)
        return _Binding(module.path, module.directory, imports, {k: tuple(v) for k, v in resources.items()})

    def _project_module(self, qualified: str, importer: _Module) -> str | None:
        parts = qualified.split(".")
        for cut in range(len(parts), 0, -1):
            found = self._index.resolve_module(".".join(parts[:cut]), importer.name)
            if found is not None:
                return found
        return None

    def _storage(self, output: AssetOutput, module: _Module, bindings: list[_Binding]) -> tuple[AssetStorage, ...]:
        if output.io_manager is not None:
            candidates = tuple(_variants(self._evaluator.value(output.io_manager, module)))
            resource = "io_manager_def"
        else:
            candidates, resource = _bound(bindings, output.io_manager_key, module), output.io_manager_key
        key = [part for part in output.key.split("/") if part]
        found: dict[Dataset, tuple[str, set[str]]] = {}  # dataset -> manager, labels ("" = every deployment)
        for label, candidate in candidates:
            if not isinstance(candidate, _Instance) or candidate.manager is None or not key:
                continue
            dataset = candidate.manager.dataset(candidate.config, key, output.schema)
            if dataset is not None:
                found.setdefault(dataset, (candidate.callee, set()))[1].add(label)
        return tuple(
            AssetStorage(dataset, manager, resource, () if "" in labels else tuple(sorted(labels)))
            for dataset, (manager, labels) in found.items()
        )


def _bound(bindings: list[_Binding], resource: str, module: _Module) -> tuple[_Variant, ...]:
    """The candidates for ``resource`` of the nearest bindings covering ``module`` that bind it."""
    ranked: dict[tuple[int, int], list[_Binding]] = defaultdict(list)
    for binding in bindings:
        if binding.imports_module(module.name):
            ranked[(0, 0)].append(binding)
        elif binding.above(module.directory):
            ranked[(1, -len(PurePosixPath(binding.directory).parts) if binding.directory else 0)].append(binding)
    for rank in sorted(ranked):
        found = [c for binding in ranked[rank] for c in binding.resources.get(resource, ())]
        if found:
            return tuple(found)
    return ()


def _parse(path: str, text: str) -> _Module | None:
    try:
        return _Module(path, ast.parse(text), binds="Definitions" in text or "with_resources" in text)
    except (SyntaxError, ValueError, RecursionError):
        return None


def _class_string(node: ast.ClassDef, name: str) -> str:
    """A string class attribute (``extension = ".parquet"``, ``extension: str = ".parquet"``)."""
    value: ast.expr | None
    for statement in node.body:
        if isinstance(statement, ast.Assign):
            targets, value = statement.targets, statement.value
        elif isinstance(statement, ast.AnnAssign):
            targets, value = [statement.target], statement.value
        else:
            continue
        if any(isinstance(target, ast.Name) and target.id == name for target in targets):
            return string(value)
    return ""


def _shared(left: str, right: str) -> int:
    count = 0
    for a, b in zip(PurePosixPath(left).parts[:-1], PurePosixPath(right).parts[:-1], strict=False):
        if a != b:
            break
        count += 1
    return count


# ------------------------------------------------------------------ extraction
def with_storage(dags: tuple[Dag, ...], storage: DagsterStorage, path: str) -> tuple[Dag, ...]:
    """Dagster assets named where their IO managers store them (unchanged where that is not known)."""

    def stored(refs: tuple[AssetRef, ...]) -> tuple[AssetRef, ...]:
        found: list[AssetRef] = []
        for ref in refs:
            places = storage.storage(ref.value, path) if ref.namespace == NAMESPACE else ()
            if not places:
                found.append(ref)
            for place in places:
                attributes: tuple[tuple[str, str], ...] = (
                    ("asset_key", ref.value), ("io_manager", place.manager), ("io_manager_key", place.resource),
                )  # fmt: skip
                if place.variants:
                    attributes = (*attributes, ("deployment", ",".join(place.variants)))
                found.append(replace(ref, dataset=place.dataset, attributes=attributes, variants=place.variants))
        return tuple(found)

    return tuple(
        replace(dag, tasks=tuple(replace(t, inlets=stored(t.inlets), outlets=stored(t.outlets)) for t in dag.tasks))
        if dag.framework == "dagster"
        else dag
        for dag in dags
    )
