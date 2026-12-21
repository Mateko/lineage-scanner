"""Table schemas from Django models, as Django creates their tables.

A model is a class that derives from ``django.db.models.Model``, through classes of the code base or of
``django.contrib``. Its table is its ``Meta.db_table`` or ``<app label>_<class name in lower case>``; the app label is
the ``label`` of the app's ``AppConfig`` or the last part of the package that holds its ``models`` module
(``hc/api/models.py``: ``api``). Its columns are its fields and those of the abstract models it derives from, in order,
after the primary key Django adds (``id``, of the type ``DEFAULT_AUTO_FIELD`` names: ``BIGINT`` unless it says
otherwise); a field set to ``None`` is one of a base it has not. A foreign key is the column
``<name>_id`` of the type of the key it refers to; a many-to-many field is a table of its own
(``<table>_<field>``). Types are written as Django creates them on PostgreSQL (``VARCHAR(20)``, ``TIMESTAMP WITH
TIME ZONE``, ``JSONB``); a field is nullable when it says ``null=True``.

A child of a concrete model is a table of its own with a key referring to its parent's (``<parent>_ptr_id``); a proxy
is its parent's table. Relations in both directions are kept for queries: ``order.buyer``, ``person.orders``
(``related_name``), ``check.ping_set``. Python is read with :mod:`ast`, so nothing is imported or run.
"""

from __future__ import annotations

import ast
import re
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from typing import Final

from lineage_scanner.analysis.code.declarations import (
    Declarations,
    DeclaredClass,
    PythonModule,
    assigned,
    flag,
    keywords,
    last,
    string,
)
from lineage_scanner.domain.models import SchemaField
from lineage_scanner.schemas.orm.model import DeclaredModel, Framework, Relation

_BASES: Final = frozenset(
    {"django.db.models.Model", "django.db.models.base.Model", "django.contrib.gis.db.models.Model"}
)
_FIELD_MODULES: Final = ("django.db.models", "django.contrib.postgres.fields", "django.contrib.gis.db.models")
_TYPES: Final = {
    "AutoField": "INTEGER", "BigAutoField": "BIGINT", "SmallAutoField": "SMALLINT", "BinaryField": "BYTEA",
    "BooleanField": "BOOLEAN", "NullBooleanField": "BOOLEAN", "CharField": "VARCHAR", "DateField": "DATE",
    "DateTimeField": "TIMESTAMP WITH TIME ZONE", "DecimalField": "NUMERIC", "DurationField": "INTERVAL",
    "EmailField": "VARCHAR", "FileField": "VARCHAR", "FilePathField": "VARCHAR", "FloatField": "DOUBLE PRECISION",
    "ImageField": "VARCHAR", "IntegerField": "INTEGER", "BigIntegerField": "BIGINT", "GenericIPAddressField": "INET",
    "IPAddressField": "INET", "JSONField": "JSONB", "PositiveBigIntegerField": "BIGINT",
    "PositiveIntegerField": "INTEGER", "PositiveSmallIntegerField": "SMALLINT", "SlugField": "VARCHAR",
    "SmallIntegerField": "SMALLINT", "TextField": "TEXT", "TimeField": "TIME", "URLField": "VARCHAR",
    "UUIDField": "UUID", "HStoreField": "HSTORE", "CICharField": "CITEXT", "CIEmailField": "CITEXT",
    "CITextField": "CITEXT", "SearchVectorField": "TSVECTOR", "IntegerRangeField": "INT4RANGE",
    "BigIntegerRangeField": "INT8RANGE", "DecimalRangeField": "NUMRANGE", "DateTimeRangeField": "TSTZRANGE",
    "DateRangeField": "DATERANGE",
}  # fmt: skip
"""Django's fields by the type their column has on PostgreSQL."""
_LENGTHS: Final = {"EmailField": 254, "FileField": 100, "FilePathField": 100, "ImageField": 100, "SlugField": 50,
                   "URLField": 200}  # fmt: skip
_FOREIGN: Final = frozenset({"ForeignKey", "OneToOneField", "ParentalKey", "TreeForeignKey", "TreeOneToOneField"})
_MANY: Final = frozenset({"ManyToManyField", "ParentalManyToManyField", "TreeManyToManyField"})
_NO_COLUMN: Final = frozenset({"GenericForeignKey", "GenericRelation", "ManyToManyRel", "ForeignObject"})
_NESTED: Final = frozenset({"ArrayField", "GeneratedField"})
"""Fields whose column is of the type of another field."""
_PARENT: Final = "parent"
"""The kind of the key Django adds to the child of a concrete model."""
_MAX_DEPTH: Final = 12

BUILTINS: Final = {
    "django/contrib/auth/base_user.py": """
from django.db import models

class AbstractBaseUser(models.Model):
    password = models.CharField(max_length=128)
    last_login = models.DateTimeField(blank=True, null=True)

    class Meta:
        abstract = True
""",
    "django/contrib/auth/models.py": """
from django.contrib.auth.base_user import AbstractBaseUser
from django.contrib.contenttypes.models import ContentType
from django.db import models

class Permission(models.Model):
    name = models.CharField(max_length=255)
    content_type = models.ForeignKey(ContentType, models.CASCADE)
    codename = models.CharField(max_length=100)

    class Meta:
        app_label = "auth"

class Group(models.Model):
    name = models.CharField(max_length=150, unique=True)
    permissions = models.ManyToManyField(Permission, blank=True)

    class Meta:
        app_label = "auth"

class PermissionsMixin(models.Model):
    is_superuser = models.BooleanField(default=False)
    groups = models.ManyToManyField(Group, blank=True, related_name="user_set", related_query_name="user")
    user_permissions = models.ManyToManyField(Permission, blank=True, related_name="user_set",
                                              related_query_name="user")

    class Meta:
        abstract = True

class AbstractUser(AbstractBaseUser, PermissionsMixin):
    username = models.CharField(max_length=150, unique=True)
    first_name = models.CharField(max_length=150, blank=True)
    last_name = models.CharField(max_length=150, blank=True)
    email = models.EmailField(blank=True)
    is_staff = models.BooleanField(default=False)
    is_active = models.BooleanField(default=True)
    date_joined = models.DateTimeField()

    class Meta:
        abstract = True

class User(AbstractUser):
    class Meta:
        app_label = "auth"
""",
    "django/contrib/contenttypes/models.py": """
from django.db import models

class ContentType(models.Model):
    app_label = models.CharField(max_length=100)
    model = models.CharField(max_length=100)

    class Meta:
        db_table = "django_content_type"
""",
    "django/contrib/sessions/base_session.py": """
from django.db import models

class AbstractBaseSession(models.Model):
    session_key = models.CharField(max_length=40, primary_key=True)
    session_data = models.TextField()
    expire_date = models.DateTimeField(db_index=True)

    class Meta:
        abstract = True
""",
    "django/contrib/sessions/models.py": """
from django.contrib.sessions.base_session import AbstractBaseSession

class Session(AbstractBaseSession):
    class Meta:
        db_table = "django_session"
""",
    "django/contrib/admin/models.py": """
from django.conf import settings
from django.contrib.contenttypes.models import ContentType
from django.db import models

class LogEntry(models.Model):
    action_time = models.DateTimeField()
    user = models.ForeignKey(settings.AUTH_USER_MODEL, models.CASCADE)
    content_type = models.ForeignKey(ContentType, models.SET_NULL, blank=True, null=True)
    object_id = models.TextField(blank=True, null=True)
    object_repr = models.CharField(max_length=200)
    action_flag = models.PositiveSmallIntegerField()
    change_message = models.TextField(blank=True)

    class Meta:
        db_table = "django_admin_log"
""",
    "django/contrib/sites/models.py": """
from django.db import models

class Site(models.Model):
    domain = models.CharField(max_length=100, unique=True)
    name = models.CharField(max_length=50)

    class Meta:
        db_table = "django_site"
""",
}
"""The models of ``django.contrib`` code bases use, as Django 6 declares them (their auto fields are ``AutoField``)."""
_SETTINGS: Final = ("AUTH_USER_MODEL", "DEFAULT_AUTO_FIELD", "ROOT_URLCONF")
_SWAPPED: Final = "django.contrib.auth.models.User"
DJANGO_HINT: Final = (
    r"from\s+django\.db\s+import\s[^\n]*\bmodels\b|import\s+django\.db\.models\b|django\.contrib\.\w+\.models"
    r"|from\s+django\.db\.models\s+import\s[^\n]*\b(?:Model|\w+Field|ForeignKey)\b"
    r"|AppConfig\b|AUTH_USER_MODEL|DEFAULT_AUTO_FIELD|INSTALLED_APPS"
    r"|class\s+\w+\([^)]*Model\b"  # an abstract base of models that imports only other bases
)
"""What a module that declares Django models, or says which, mentions: its models, app configurations, settings.

Every branch starts with a literal, so a search skips the positions where none can start (``\\b`` first would not).
"""
_MIGRATION: Final = re.compile(r"\bmigrations\.Migration\b")


def builtin_modules() -> list[PythonModule]:
    """The modules of :data:`BUILTINS`."""
    return [module for path, source in BUILTINS.items() if (module := PythonModule.parse(path, source)) is not None]


@dataclass(frozen=True, slots=True)
class DjangoSettings:
    """What the settings and app configurations of a project say about its models."""

    user_model: str = "auth.User"
    auto_field: str = "BigAutoField"
    """``DEFAULT_AUTO_FIELD``: ``BigAutoField`` since Django 6."""
    labels: Mapping[str, str] = field(default_factory=dict)
    """App package (``hc.api``) -> its label."""
    auto_fields: Mapping[str, str] = field(default_factory=dict)
    """App package -> the ``default_auto_field`` of its configuration."""
    installed: Mapping[str, str] = field(default_factory=dict)
    """The apps of ``django.contrib`` the settings name (``django.contrib.auth``) -> the file of those settings."""
    root_urlconf: str = ""
    """``ROOT_URLCONF``: the module whose ``urlpatterns`` route the project's requests."""

    @classmethod
    def of(cls, modules: Iterable[PythonModule]) -> DjangoSettings:
        found: dict[str, str] = {}
        labels: dict[str, str] = {}
        auto_fields: dict[str, str] = {}
        installed: dict[str, str] = {}
        for module in sorted(modules, key=lambda m: ("test" in m.path, m.path)):
            if "settings" in module.name and module.source.find("django.contrib.") >= 0:
                for node in ast.walk(module.tree):
                    text = string(node) if isinstance(node, ast.Constant) else ""
                    if text.startswith("django.contrib.") and text.count(".") == 2:
                        installed.setdefault(text, module.path)
            for statement in module.tree.body:
                if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
                    target = statement.targets[0]
                    if isinstance(target, ast.Name) and target.id in _SETTINGS:
                        found.setdefault(target.id, string(statement.value))
                elif isinstance(statement, ast.ClassDef) and any(last(b) == "AppConfig" for b in statement.bases):
                    name = string(assigned(statement.body, "name"))
                    if name:
                        labels[name] = string(assigned(statement.body, "label")) or name.rpartition(".")[2]
                        auto = string(assigned(statement.body, "default_auto_field"))
                        if auto:
                            auto_fields[name] = auto.rpartition(".")[2]
        user = found.get("AUTH_USER_MODEL") or "auth.User"
        auto = (found.get("DEFAULT_AUTO_FIELD") or "BigAutoField").rpartition(".")[2]
        return cls(user, auto, labels, auto_fields, installed, found.get("ROOT_URLCONF", ""))


@dataclass(slots=True)
class _Field:
    attribute: str
    kind: str
    """The class of the field, as Django names it (a custom field: the Django field it derives from)."""
    column: SchemaField
    call: ast.Call | None = None
    """What declares it (``None``: Django adds it)."""
    module: PythonModule | None = None
    """The module it is declared in: that of an abstract model for the fields it gives."""


@dataclass(slots=True)
class _Model:
    declared: DeclaredClass
    label: str
    abstract: bool
    proxy: bool
    meta: dict[str, ast.expr]
    own: list[_Field]
    managers: list[str]
    removed: set[str]
    """Fields of its bases it has not (``email = None``)."""
    table: str = ""
    fields: list[_Field] = field(default_factory=list)
    """Its own and those of the abstract models it derives from, its key first."""
    parents: list[_Model] = field(default_factory=list)
    """The concrete models it derives from."""

    @property
    def name(self) -> str:
        return self.declared.name

    @property
    def class_name(self) -> str:
        return self.declared.node.name

    @property
    def key(self) -> _Field | None:
        return next((f for f in self.fields if f.column.primary_key), None)


def django_models(classes: Declarations[DeclaredClass], settings: DjangoSettings) -> Iterator[DeclaredModel]:
    """The models of the code base and of ``django.contrib`` with their tables, columns and relations."""
    return _Models(classes, settings).declared()


class _Models:
    def __init__(self, classes: Declarations[DeclaredClass], settings: DjangoSettings) -> None:
        self._classes = classes
        self._settings = settings
        self._kinds: dict[str, str] = {}
        self._models: dict[str, _Model] = {}
        self._known: dict[str, bool] = {}
        for declared in classes.values():
            if declared.name == _SWAPPED and settings.user_model != "auth.User":
                continue
            if self._is_model(declared, 0):
                model = self._model(declared)
                self._models[model.name] = model
        self._by_label = {(m.label, m.class_name.lower()): m for m in self._models.values() if not m.abstract}

    # ---------------------------------------------------------------------------------------------- models
    def _is_model(self, declared: DeclaredClass, depth: int) -> bool:
        """It derives from Django's ``Model``: through classes of the code base, or from a base the code base does not
        declare (``TimeStampedModel``) where it has fields of Django."""
        if declared.name in self._known:
            return self._known[declared.name]
        self._known[declared.name] = False  # a cycle of bases is no model
        found = False
        for base in declared.bases:
            parent = self._classes.find(base, declared.module.name)
            if base in _BASES or (parent is not None and depth < _MAX_DEPTH and self._is_model(parent, depth + 1)):
                found = True
                break
            if parent is None and not base.startswith("django.") and _fields_of_django(declared):
                found = True  # a model of another library: TimeStampedModel, celery-beat's PeriodicTask
                break
        self._known[declared.name] = found
        return found

    def _model(self, declared: DeclaredClass) -> _Model:
        meta_class = next((n for n in declared.node.body if isinstance(n, ast.ClassDef) and n.name == "Meta"), None)
        meta: dict[str, ast.expr] = {}
        for statement in meta_class.body if meta_class is not None else ():
            if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
                target = statement.targets[0]
                if isinstance(target, ast.Name):
                    meta[target.id] = statement.value
        own: list[_Field] = []
        managers: list[str] = []
        removed: set[str] = set()
        for statement in declared.node.body:
            if not isinstance(statement, ast.Assign | ast.AnnAssign) or statement.value is None:
                continue
            target = statement.targets[0] if isinstance(statement, ast.Assign) else statement.target
            if not isinstance(target, ast.Name):
                continue
            if isinstance(statement.value, ast.Constant) and statement.value.value is None:
                removed.add(target.id)
            if not isinstance(statement.value, ast.Call):
                continue
            found = self._field(target.id, statement.value, declared.module)
            if found is not None:
                own.append(found)
            elif _is_manager(statement.value):
                managers.append(target.id)
        label = string(meta.get("app_label")) or self._label(declared.module.name)
        abstract, proxy = flag(meta.get("abstract")) is True, flag(meta.get("proxy")) is True
        return _Model(declared, label, abstract, proxy, meta, own, managers, removed)

    def _label(self, module: str) -> str:
        """The label of the app a module belongs to."""
        parts = module.split(".")
        package = parts[: parts.index("models")] if "models" in parts else parts[:-1]
        dotted = ".".join(package)
        for name, label in sorted(self._settings.labels.items(), key=lambda item: -len(item[0])):
            if dotted == name or dotted.endswith(f".{name}"):
                return label
        return package[-1] if package else module

    def _field(self, attribute: str, call: ast.Call, module: PythonModule) -> _Field | None:
        qualified = module.qualified(call.func)
        kind = self._kind(qualified, module, 0)
        if not kind or kind in _NO_COLUMN:
            return None
        given = keywords(call)
        name = string(given.get("db_column")) or (f"{attribute}_id" if kind in _FOREIGN else attribute)
        data_type = self._type(kind, call, given, module)
        primary_key = flag(given.get("primary_key")) is True
        nullable = flag(given.get("null")) is True and not primary_key
        described = string(given.get("db_comment")) or string(given.get("help_text"))
        return _Field(attribute, kind, SchemaField(name, data_type, nullable, primary_key, described), call, module)

    def _type(self, kind: str, call: ast.Call, given: dict[str, ast.expr], module: PythonModule) -> str:
        """The type of a field's column on PostgreSQL (``""`` for a foreign key: that of the key it refers to)."""
        inner = call.args[0] if call.args else given.get("base_field")
        if kind == "GeneratedField":
            inner = given.get("output_field")
        if kind in _NESTED:
            if not isinstance(inner, ast.Call):
                return ""
            element = self._type(self._kind(module.qualified(inner.func), module, 0), inner, keywords(inner), module)
            return f"{element}[]" if element and kind == "ArrayField" else element
        return "" if kind in _FOREIGN else _sized(kind, given)

    def _kind(self, qualified: str, module: PythonModule, depth: int) -> str:
        """The Django field a callee is, through the fields the code base derives from them (``""``: none)."""
        if qualified in self._kinds:
            return self._kinds[qualified]
        name = qualified.rpartition(".")[2]
        kind = ""
        if qualified.startswith(_FIELD_MODULES) and (name in _TYPES or name in _FOREIGN | _MANY | _NO_COLUMN | _NESTED):
            kind = name
        elif (declared := self._classes.find(qualified, module.name)) is not None and depth < _MAX_DEPTH:
            kind = next((k for b in declared.bases if (k := self._kind(b, declared.module, depth + 1))), "")
        elif name.endswith("Field") or name in _FOREIGN | _MANY:
            kind = name if name in _FOREIGN | _MANY else "Field"  # a field of another library: a column
        self._kinds[qualified] = kind
        return kind

    # ---------------------------------------------------------------------------------------- inheritance
    def declared(self) -> Iterator[DeclaredModel]:
        for model in self._models.values():
            self._complete(model, set())
        joins: list[DeclaredModel] = []
        reverse: dict[str, list[Relation]] = defaultdict(list)
        forward: dict[str, list[Relation]] = defaultdict(list)
        for model in self._models.values():
            if model.abstract or model.proxy:
                continue
            for item in model.fields:
                if item.kind in _FOREIGN:
                    self._foreign(model, item, forward, reverse)
                elif item.kind in _MANY:
                    join = self._many(model, item, forward, reverse)
                    if join is not None:
                        joins.append(join)
        for model in self._models.values():
            if model.abstract:
                continue
            shared = (
                model.parents[0].name if model.proxy and model.parents else model.name
            )  # a proxy's are its parent's
            yield self._declared(model, forward[shared], reverse[shared])
        yield from joins

    def _complete(self, model: _Model, seen: set[str]) -> None:
        """Its fields, of the abstract models it derives from too, and its table."""
        if model.fields or model.name in seen:
            return
        seen.add(model.name)
        inherited: list[_Field] = []
        for base in model.declared.bases:
            parent = self._find(base, model.declared.module)
            if parent is None:
                continue
            self._complete(parent, seen)
            model.managers.extend(m for m in parent.managers if m not in model.managers)
            if parent.abstract:
                inherited.extend(parent.fields)
            else:
                model.parents.append(parent)
        own = {f.attribute for f in model.own} | model.removed
        fields = [f for f in inherited if f.attribute not in own] + model.own
        if model.proxy and model.parents:
            model.table, model.fields = model.parents[0].table, model.parents[0].fields
            return
        if not model.abstract and not any(f.column.primary_key for f in fields):
            fields.insert(0, self._parent_pointer(model) if model.parents else self._auto_key(model))
        fields.sort(key=lambda f: not f.column.primary_key)  # stable: Django creates the key first
        model.fields = fields
        db_table = string(model.meta.get("db_table"))
        model.table = db_table or ("" if model.abstract else f"{model.label}_{model.class_name.lower()}")

    def _auto_key(self, model: _Model) -> _Field:
        """The ``id`` Django adds to a model that declares no key."""
        auto = self._auto_field(model)
        return _Field("id", auto, SchemaField("id", _TYPES.get(auto, "BIGINT"), False, True))

    def _auto_field(self, model: _Model) -> str:
        """The field of the key Django adds to a model of its app: the apps of Django declare ``AutoField``."""
        if model.name.startswith("django.contrib."):
            return "AutoField"
        return self._settings.auto_fields.get(self._app(model), self._settings.auto_field)

    @staticmethod
    def _parent_pointer(model: _Model) -> _Field:
        """The key of a child of a concrete model: ``<parent>_ptr_id``, referring to the parent's key."""
        parent = model.parents[0]
        key = parent.key
        references = f"{parent.table}.{key.column.name}" if key is not None else parent.table
        name = f"{parent.class_name.lower()}_ptr"
        data_type = key.column.data_type if key is not None else ""
        column = SchemaField(f"{name}_id", data_type, False, True, f"References {references}.", references)
        return _Field(name, _PARENT, column)

    def _app(self, model: _Model) -> str:
        return next((name for name, label in self._settings.labels.items() if label == model.label), "")

    def _find(self, name: str, module: PythonModule) -> _Model | None:
        declared = self._classes.find(name, module.name)
        return self._models.get(declared.name) if declared is not None else None

    # ------------------------------------------------------------------------------------------ relations
    def _target(self, model: _Model, item: _Field) -> _Model | None:
        """The model a relation refers to."""
        if item.call is None:
            return None
        node = item.call.args[0] if item.call.args else keywords(item.call).get("to")
        return self._referenced(model, node, item.module) if node is not None else None

    def _referenced(self, model: _Model, node: ast.expr, module: PythonModule | None) -> _Model | None:
        """The model ``"self"``, ``"app.Model"``, ``"Model"``, a class or ``settings.AUTH_USER_MODEL`` is, as
        ``module`` names it."""
        module = module or model.declared.module
        text = string(node)
        if not text and last(node) == "AUTH_USER_MODEL":
            text = self._settings.user_model
        if not text:
            return self._find(module.qualified(node), module)
        if text == "self":
            return model
        label, _, name = text.rpartition(".")
        found = self._by_label.get((label or self._label(module.name), name.lower()))
        return found or self._find(text, module)

    def _foreign(
        self, model: _Model, item: _Field, forward: dict[str, list[Relation]], reverse: dict[str, list[Relation]]
    ) -> None:
        target = self._target(model, item)
        if target is None:
            return
        given = keywords(item.call) if item.call is not None else {}
        key = _referred(target, string(given.get("to_field")))
        if key is not None:
            item.column = replace(
                item.column,
                data_type=item.column.data_type or key.column.data_type,
                references=f"{target.table}.{key.column.name}",
                description=item.column.description or f"References {target.table}.{key.column.name}.",
            )
        one = item.kind.startswith(("OneToOne", "TreeOneToOne"))
        forward[model.name].append(Relation(item.attribute, item.attribute, target.name, item.column.name, own=True))
        accessor, query = self._reverse_names(model, item, given, one)
        reverse[target.name].append(Relation(accessor, query, model.name, item.column.name, many=not one))

    def _many(
        self, model: _Model, item: _Field, forward: dict[str, list[Relation]], reverse: dict[str, list[Relation]]
    ) -> DeclaredModel | None:
        target = self._target(model, item)
        if target is None:
            return None
        given = keywords(item.call) if item.call is not None else {}
        join: DeclaredModel | None = None
        if "through" in given:
            through = self._referenced(model, given["through"], item.module)
            if through is None:
                return None
            through_name = through.name
        else:
            join = self._join(model, item, target, given)
            through_name = join.name
        forward[model.name].append(
            Relation(item.attribute, item.attribute, target.name, many=True, through=through_name)
        )
        accessor, query = self._reverse_names(model, item, given, one=False)
        reverse[target.name].append(Relation(accessor, query, model.name, many=True, through=through_name))
        return join

    def _join(self, model: _Model, item: _Field, target: _Model, given: dict[str, ast.expr]) -> DeclaredModel:
        """The table Django creates for a many-to-many field."""
        table = string(given.get("db_table")) or f"{model.table}_{item.attribute}"
        source, other = model.class_name.lower(), target.class_name.lower()
        if model is target:
            source, other = f"from_{source}", f"to_{other}"
        auto = self._auto_field(model)
        columns: dict[str, SchemaField] = {"id": SchemaField("id", _TYPES.get(auto, "BIGINT"), False, True)}
        relations: list[Relation] = []
        for name, side in ((source, model), (other, target)):
            key = side.key
            references = f"{side.table}.{key.column.name}" if key is not None else side.table
            data_type = key.column.data_type if key is not None else ""
            columns[name] = SchemaField(f"{name}_id", data_type, False, False, f"References {references}.", references)
            columns[f"{name}_id"] = columns[name]
            relations.append(Relation(name, name, side.name, f"{name}_id", own=True))
        joined = f"{model.name}_{item.attribute}"
        return DeclaredModel(
            joined, table, Framework.DJANGO, columns, tuple(relations), ("objects",), source=self._source(model)
        )

    def _source(self, model: _Model) -> str:
        """The file that declares a model's table: that of the settings installing it for a model of Django."""
        path = model.declared.module.path
        if not model.name.startswith("django.contrib."):
            return path
        app = ".".join(model.name.split(".")[:3])
        return self._settings.installed.get(app, "")

    def _reverse_names(self, model: _Model, item: _Field, given: dict[str, ast.expr], one: bool) -> tuple[str, str]:
        """The attribute the rows referred to reach these by, and the name queries do."""
        default = string(model.meta.get("default_related_name"))
        related = string(given.get("related_name")) or default
        name = model.class_name.lower()
        related = related.replace("%(class)s", name).replace("%(app_label)s", model.label)
        query = string(given.get("related_query_name")) or related or name
        if related.endswith("+"):
            return "", query.rstrip("+")
        return related or (name if one else f"{name}_set"), query.replace("%(class)s", name)

    def _declared(self, model: _Model, forward: list[Relation], reverse: list[Relation]) -> DeclaredModel:
        columns: dict[str, SchemaField] = {}
        for item in model.fields:
            if item.kind in _MANY:
                continue
            columns.setdefault(item.attribute, item.column)
            if item.kind in _FOREIGN or item.kind == _PARENT:
                columns.setdefault(item.column.name, item.column)
        relations = list(forward)
        parents: list[str] = []
        for parent in model.parents:
            parents.append(parent.name)
            if model.proxy:
                continue
            pointer = f"{parent.class_name.lower()}_ptr"
            relations.append(Relation(pointer, pointer, parent.name, f"{pointer}_id", own=True))
        relations.extend(reverse)
        return DeclaredModel(
            model.name, model.table, Framework.DJANGO, columns, tuple(relations),
            tuple(dict.fromkeys(("objects", *model.managers))), tuple(parents), declares=not model.proxy,
            source=self._source(model),
        )  # fmt: skip


def _sized(kind: str, given: dict[str, ast.expr]) -> str:
    """The type of a column of a field that is no relation, array or generated column, on PostgreSQL."""
    data_type = _TYPES.get(kind, "")
    if data_type == "VARCHAR":
        length = given.get("max_length")
        size = (
            length.value if isinstance(length, ast.Constant) and isinstance(length.value, int) else _LENGTHS.get(kind)
        )
        return f"VARCHAR({size})" if size else data_type
    if data_type == "NUMERIC":
        digits, places = given.get("max_digits"), given.get("decimal_places")
        sizes = [str(n.value) for n in (digits, places) if isinstance(n, ast.Constant) and isinstance(n.value, int)]
        return f"NUMERIC({', '.join(sizes)})" if len(sizes) == 2 else data_type
    return data_type


def _referred(target: _Model, to_field: str) -> _Field | None:
    """The field of ``target`` a foreign key refers to: its key, or the field ``to_field`` names."""
    if to_field:
        return next((f for f in target.fields if to_field in (f.attribute, f.column.name)), None)
    return target.key


def _fields_of_django(declared: DeclaredClass) -> bool:
    """The class has fields of Django (``models.CharField(...)``)."""
    for statement in declared.node.body:
        value = statement.value if isinstance(statement, ast.Assign | ast.AnnAssign) else None
        if isinstance(value, ast.Call) and declared.module.qualified(value.func).startswith(_FIELD_MODULES):
            return True
    return False


def _is_manager(call: ast.Call) -> bool:
    """``objects = CheckManager()``, ``Manager.from_queryset(QS)()``, ``QS.as_manager()``."""
    callee = call.func.func if isinstance(call.func, ast.Call) else call.func
    name = last(callee)
    return name.endswith("Manager") or name in ("as_manager", "from_queryset")


def with_builtins(modules: Iterable[PythonModule]) -> list[PythonModule]:
    """``modules`` with those of ``django.contrib`` where they use Django."""
    modules = list(modules)
    if any("django" in module.source for module in modules):
        modules.extend(builtin_modules())
    return modules


def is_migration(path: str, source: str) -> bool:
    """A migration of Django: what it creates, the models declare."""
    return "/migrations/" in f"/{path}" and _MIGRATION.search(source) is not None
