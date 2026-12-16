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
import hashlib
import itertools
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from pathlib import PurePosixPath
from typing import Final, Protocol

from lineage_scanner.analysis.code.dagster import FRAMEWORK, NAMESPACE, AssetOutput, asset_outputs
from lineage_scanner.analysis.code.modules import ModuleIndex, common_prefix, import_aliases, is_package, module_name
from lineage_scanner.analysis.code.orchestration import AssetRef, Dag, dotted_name, keyword, placeholder, string
from lineage_scanner.domain.models import Dataset, DatasetKind
from lineage_scanner.domain.naming import DatasetResolver

_MAX_DEPTH: Final = 12
_MAX_OPTIONS: Final = 16
_BINDS: Final = ("Definitions", "with_resources")
_DEFINES: Final = ("asset", "Asset")
_FIELD: Final = re.compile(r"\{([\w.]+)\}")
_TEST_NAME: Final = re.compile(r"^(?:test_.*|.*_test|conftest)\.py$")
_TEST_DIRS: Final = frozenset({"test", "tests", "testing"})
_RESOLVER: Final = DatasetResolver()

type Reader = Callable[[str], str | None]
type _Entries = tuple[tuple[str, tuple[AssetStorage, ...]], ...]
"""The definitions of one asset key: the defining file and the storage there."""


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


def storage_digest(storage: Iterable[AssetStorage]) -> str:
    """Stable digest of where an asset is stored (incremental-scan traces)."""
    text = "\n".join(f"{s.dataset.id}\x1f{s.manager}\x1f{s.resource}\x1f{','.join(s.variants)}" for s in storage)
    return hashlib.blake2b(text.encode(), digest_size=12).hexdigest()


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
    """A ``DbIOManager``: table ``key[-1]`` in the schema of the metadata / config / key prefix.

    ``database_field`` / ``schema_field`` name the configuration fields of the database (part of the table's name
    for Snowflake and BigQuery) and of the schema; ``path`` is the template of a table stored as files (Delta Lake:
    ``{root_uri}/{schema}/{table}``).
    """

    system: str
    database_field: str = ""
    schema_field: str = "schema"
    path: str = ""

    def dataset(self, config: Mapping[str, object], key: list[str], schema: str) -> Dataset | None:
        table = key[-1]
        schema = schema or _text(config.get(self.schema_field)) or (key[-2] if len(key) > 1 else "") or "public"
        if self.path:
            located = _template(self.path, {**config, "schema": schema, "table": table}, {})
            return _RESOLVER.resolve(located, DatasetKind.FILE)
        name = ".".join(part for part in (_text(config.get(self.database_field)), schema, table) if part)
        return _RESOLVER.table(name, self.system) or Dataset(self.system, name, DatasetKind.TABLE)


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
    **dict.fromkeys(_DUCKDB, _TableManager("duckdb")),  # ``database`` is the file, not part of the name
    **dict.fromkeys(_DELTA, _TableManager("delta", path="{root_uri}/{schema}/{table}")),
    **dict.fromkeys(_ICEBERG, _TableManager("iceberg", schema_field="namespace")),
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
    distinct = _distinct(
        (_joined(label, inner), option)
        for label, value in variants
        for inner, option in (value.options if isinstance(value, _Choice) else (("", value),))
    )
    return distinct[0][1] if len(distinct) == 1 else _Choice(tuple(distinct))


def _distinct(variants: Iterable[_Variant]) -> list[_Variant]:
    """The first ``_MAX_OPTIONS`` distinct variants (compared, not hashed: configurations are dictionaries)."""
    found: list[_Variant] = []
    for variant in variants:
        if variant not in found:
            found.append(variant)
            if len(found) == _MAX_OPTIONS:
                break
    return found


def _entries(options: Iterable[_Variant]) -> dict[str, list[_Variant]]:
    """The entries of labelled dictionaries by key, each labelled as its dictionary (other options are ignored)."""
    found: dict[str, list[_Variant]] = defaultdict(list)
    for label, option in options:
        for key, value in option.items() if isinstance(option, dict) else ():
            found[key].append((label, value))
    return found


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


# ------------------------------------------------------------------ modules and evaluation
class _Module:
    """One Python file: its top-level bindings, imports and classes."""

    def __init__(self, path: str, name: str, tree: ast.Module, *, binds: bool = True) -> None:
        self.path = path
        self.name = name
        self.tree = tree
        self.binds = binds
        """Whether it may bind resources (mentions ``Definitions`` / ``with_resources``)."""
        parent = PurePosixPath(path).parent
        self.directory = "" if parent.as_posix() == "." else parent.as_posix()
        self.depth = len(parent.parts)
        self.imports = import_aliases(tree.body, name, package=is_package(path))
        self.bindings: dict[str, ast.expr] = {}
        self.classes: dict[str, ast.ClassDef] = {}
        for node in tree.body:
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        self.bindings[target.id] = node.value
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
                self.bindings[node.target.id] = node.value
            elif isinstance(node, ast.ClassDef):
                self.classes[node.name] = node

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
            return _Unknown(placeholder(node))
        deeper = depth + 1
        match node:
            case ast.Constant(value=value):
                return value
            case ast.JoinedStr(values=parts):
                pieces = (p.value if isinstance(p, ast.FormattedValue) else p for p in parts)
                return "".join(_text(self.value(piece, module, deeper)) for piece in pieces)
            case ast.BinOp(left=left, op=ast.Add(), right=right):
                a, b = self.value(left, module, deeper), self.value(right, module, deeper)
                if isinstance(a, dict | list) or isinstance(b, dict | list):
                    return _Unknown(placeholder(node))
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
            case ast.Subscript():
                return self._subscript(node, module, deeper)
            case ast.IfExp(body=body, orelse=orelse):
                return _either(self.value(body, module, deeper), self.value(orelse, module, deeper))
            case ast.BoolOp(op=ast.Or(), values=[first, *rest]):
                found = self.value(first, module, deeper)
                if isinstance(found, _Env) and found.default is None and rest:
                    return _Env(found.name, self.value(rest[0], module, deeper))
                return found
        return _Unknown(placeholder(node))

    def _name(self, name: str, module: _Module, depth: int) -> object:
        if name in module.bindings:
            return self.value(module.bindings[name], module, depth)
        if (origin := self._origin(name, module)) is not None and depth <= _MAX_DEPTH:
            return self._name(origin[1], origin[0], depth + 1)
        name = module.imports.get(name, name).rsplit(".", 1)[-1]
        return _Instance(name, _MANAGERS[name]) if name in _MANAGERS else _Unknown("{" + name + "}")

    def _origin(self, name: str, module: _Module) -> tuple[_Module, str] | None:
        """The project module an imported ``name`` comes from and its name there (``from proj.io import Lake``)."""
        if name in module.bindings or name not in module.imports:
            return None
        owner, _, attribute = module.imports[name].rpartition(".")
        imported = self._project(owner, module) if owner else None
        return (imported, attribute) if imported is not None else None

    def _imported(self, name: str, module: _Module) -> _Module | None:
        """The project module ``name`` is imported as (``from proj import settings``), if parsed."""
        if name in module.bindings or name not in module.imports:
            return None
        return self._project(module.imports[name], module)

    def _project(self, dotted: str, importer: _Module) -> _Module | None:
        target = self._index.resolve_module(dotted, importer.name)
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
        if "EnvVar" in callee.split(".")[-2:]:  # ``EnvVar("X")``, ``EnvVar.int("X")``
            return _Env(string(first) or "?")
        if last in {"UPath", "Path", "PurePath", "PurePosixPath", "str"}:
            return _join(*(_text(self.value(a, module, depth)) for a in node.args)) if node.args else ""
        if last == "dict":
            return self._keywords(node, module, depth)
        if (resource := self._resource_class(func, module)) is not None:  # IO managers, resources they configure
            return _Instance(resource[0], resource[1], self._keywords(node, module, depth))
        return _Unknown(placeholder(node))

    def _resource_class(self, func: ast.expr, module: _Module) -> tuple[str, _Manager | None] | None:
        """The class a callee names and how it stores assets; ``None`` if it is not a resource class."""
        name = func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else ""
        owner = self._class_owner(func, module)
        if owner is not None:
            return owner[1], self._class(*owner)
        if name in _MANAGERS:
            return name, _MANAGERS[name]
        return (name, None) if name.endswith(("Resource", "IOManager")) else None

    def _class_owner(self, func: ast.expr, module: _Module, depth: int = 0) -> tuple[_Module, str] | None:
        """The project module defining the class ``func`` names, and its name there (imports, re-exports)."""
        if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
            imported = self._imported(func.value.id, module)
            return (imported, func.attr) if imported is not None and func.attr in imported.classes else None
        if not isinstance(func, ast.Name) or depth > _MAX_DEPTH:  # re-exports may import each other
            return None
        if func.id in module.classes:
            return module, func.id
        origin = self._origin(func.id, module)
        return self._class_owner(ast.Name(origin[1]), origin[0], depth + 1) if origin is not None else None

    def _class(self, module: _Module, name: str) -> _Manager | None:
        """A project class: the storage of its first known base (with its own ``extension``), else ``None``."""
        key = (module.name, name)
        if key not in self._classes:
            self._classes[key] = None  # an inheritance cycle ends here
            node = module.classes[name]
            for base in node.bases:
                found = self._resource_class(base, module)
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
                for entry, values in _entries(_variants(self.value(item, module, depth))).items():
                    result[entry] = _choice(values)
            elif isinstance(name := self.value(key, module, depth), str):
                result[name] = self.value(item, module, depth)
        return result

    def _subscript(self, node: ast.Subscript, module: _Module, depth: int) -> object:
        if dotted_name(node.value) in {"os.environ", "environ"}:
            return _Env(string(node.slice) or "?")
        selector = self.value(node.slice, module, depth)
        found: list[_Variant] = []
        for label, option in _variants(self.value(node.value, module, depth)):
            if isinstance(option, dict):
                if isinstance(selector, str):
                    if selector in option:
                        found.append((label, option[selector]))
                else:  # chosen by the environment / at runtime: every entry, labelled by its key
                    found.extend((_joined(label, str(k)), v) for k, v in option.items())
            elif isinstance(option, list) and isinstance(selector, int) and -len(option) <= selector < len(option):
                found.append((label, option[selector]))
        return _choice(found) if found else _Unknown(placeholder(node))


# ------------------------------------------------------------------ code locations
@dataclass(frozen=True, slots=True)
class _Binding:
    """The resources one file binds (``Definitions`` / ``with_resources``) and the code it covers."""

    directory: str
    depth: int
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

    def __init__(self, assets: Mapping[str, _Entries] | Iterable[tuple[str, _Entries]] = ()) -> None:
        self._assets = dict(assets)

    def __getstate__(self) -> dict[str, _Entries]:
        return self._assets

    def __setstate__(self, state: dict[str, _Entries]) -> None:
        self._assets = state

    def __len__(self) -> int:
        return len(self._assets)

    @property
    def entries(self) -> tuple[tuple[str, _Entries], ...]:
        """The definitions of every key (what the scan cache stores)."""
        return tuple(self._assets.items())

    @classmethod
    def build(
        cls, sources: Iterable[tuple[str, str]], python_paths: Iterable[str] = (), read: Reader | None = None
    ) -> DagsterIndex:
        """Index ``sources`` (files mentioning Dagster); other project modules are read on demand by ``read``."""
        return _Builder(sources, python_paths, read).build()

    def storage(self, key: str, path: str) -> tuple[AssetStorage, ...]:
        """Where ``key`` is stored: its definition's storage, the definition closest to ``path`` if several."""
        entries = self._assets.get(key, ())
        if len(entries) == 1:
            return entries[0][1]
        shared = [(_shared(path, defined), storage) for defined, storage in entries]
        best = max((score for score, _ in shared), default=0)
        nearest = {storage for score, storage in shared if score == best}
        return nearest.pop() if len(nearest) == 1 else ()


class _Builder:
    def __init__(self, sources: Iterable[tuple[str, str]], python_paths: Iterable[str], read: Reader | None) -> None:
        self._paths = {module_name(p): p for p in python_paths}
        self._read = read
        self._texts: dict[str, str] = {}
        """Sources that neither define assets nor bind resources: parsed only if another module imports them."""
        self._modules: dict[str, _Module | None] = {}
        for path, text in sources:
            name = module_name(path)
            self._paths.setdefault(name, path)
            if any(marker in text for marker in (*_BINDS, *_DEFINES)):
                self._modules[name] = _parse(path, name, text)
            else:
                self._texts[name] = text
        self._index = ModuleIndex(self._paths)
        self._evaluator = _Evaluator(self._module, self._index)
        self._covering: dict[str, tuple[tuple[_Binding, ...], ...]] = {}

    def _module(self, name: str) -> _Module | None:
        if name not in self._modules:
            path = self._paths.get(name)
            text = self._texts.pop(name, None)
            if text is None and path and self._read:
                text = self._read(path)
            self._modules[name] = _parse(path, name, text) if path and text is not None else None
        return self._modules[name]

    def build(self) -> DagsterIndex:
        sources = [m for m in self._modules.values() if m is not None]
        bindings = [b for m in sources if not m.is_test and (b := self._binding(m)) is not None]
        assets: dict[str, list[tuple[str, tuple[AssetStorage, ...]]]] = defaultdict(list)
        for module in sources:
            for output in asset_outputs(module.tree):
                storage = self._storage(output, module, bindings) if output.stored else ()
                assets[output.key].append((module.path, storage))
        return DagsterIndex((key, tuple(entries)) for key, entries in assets.items())

    def _binding(self, module: _Module) -> _Binding | None:
        arguments = _resource_arguments(module.tree) if module.binds else iter(())
        options = (o for argument in arguments for o in _variants(self._evaluator.value(argument, module)))
        resources = {
            key: tuple(
                _distinct((_joined(label, inner), c) for label, value in values for inner, c in _variants(value))
            )
            for key, values in _entries(options).items()
        }
        if not resources:
            return None
        imports = frozenset(m for q in module.imports.values() if (m := self._project_module(q, module)) is not None)
        return _Binding(module.directory, module.depth, imports, resources)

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
            candidates, resource = self._bound(bindings, output.io_manager_key, module), output.io_manager_key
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

    def _bound(self, bindings: list[_Binding], resource: str, module: _Module) -> tuple[_Variant, ...]:
        """The candidates for ``resource`` of the nearest bindings covering ``module`` that bind it."""
        for group in self._covering_bindings(bindings, module):
            if found := tuple(c for binding in group for c in binding.resources.get(resource, ())):
                return found
        return ()

    def _covering_bindings(self, bindings: list[_Binding], module: _Module) -> tuple[tuple[_Binding, ...], ...]:
        """The bindings covering ``module``, nearest first: files importing it, then the deepest directories."""
        if module.name not in self._covering:
            ranked: dict[tuple[int, int], list[_Binding]] = defaultdict(list)
            for binding in bindings:
                if binding.imports_module(module.name):
                    ranked[(0, 0)].append(binding)
                elif binding.above(module.directory):
                    ranked[(1, -binding.depth)].append(binding)
            self._covering[module.name] = tuple(tuple(ranked[rank]) for rank in sorted(ranked))
        return self._covering[module.name]


def _parse(path: str, name: str, text: str) -> _Module | None:
    try:
        return _Module(path, name, ast.parse(text), binds=any(marker in text for marker in _BINDS))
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
    """How many directories two files share."""
    return common_prefix(PurePosixPath(left).parts[:-1], PurePosixPath(right).parts[:-1])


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
                attributes = (
                    ("asset_key", ref.value),
                    ("io_manager", place.manager),
                    ("io_manager_key", place.resource),
                )
                found.append(replace(ref, dataset=place.dataset, attributes=attributes, variants=place.variants))
        return tuple(found)

    return tuple(
        replace(dag, tasks=tuple(replace(t, inlets=stored(t.inlets), outlets=stored(t.outlets)) for t in dag.tasks))
        if dag.framework == FRAMEWORK
        else dag
        for dag in dags
    )
