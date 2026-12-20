"""Django models: the tables Django creates for them, and what code does to them through the ORM."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

from lineage_scanner.config import ScanConfig
from lineage_scanner.pipeline.scanner import Scanner, ScanResult
from lineage_scanner.schemas.orm import orm_relations

SETTINGS = """
INSTALLED_APPS = [
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "shop",
    "crm.apps.CrmConfig",
]
AUTH_USER_MODEL = "people.Person"
"""
CRM_APPS = """
from django.apps import AppConfig


class CrmConfig(AppConfig):
    name = "crm"
    label = "people"
    default_auto_field = "django.db.models.AutoField"
"""
CRM_MODELS = """
from django.contrib.auth.models import AbstractUser
from django.db import models


class Person(AbstractUser):
    phone = models.CharField(max_length=9, db_comment="Mobile")
    email = None
"""
SHOP_MODELS = """
import uuid

from django.conf import settings
from django.contrib.postgres.fields import ArrayField
from django.db import models


class Stamped(models.Model):
    created = models.DateTimeField(auto_now_add=True)

    class Meta:
        abstract = True


class Tag(models.Model):
    name = models.SlugField()

    class Meta:
        db_table = "labels"


class Parcel(models.Model):
    code = models.UUIDField(primary_key=True, default=uuid.uuid4)


class Order(Stamped):
    ref = models.CharField(max_length=20, help_text="Client reference")
    note = models.TextField(null=True, blank=True)
    buyer = models.ForeignKey(settings.AUTH_USER_MODEL, models.CASCADE, related_name="orders")
    parent = models.ForeignKey("self", models.SET_NULL, null=True)
    parcel = models.OneToOneField(Parcel, models.CASCADE, db_column="parcel_ref")
    total = models.DecimalField(max_digits=12, decimal_places=2)
    words = ArrayField(models.CharField(max_length=5))
    tags = models.ManyToManyField(Tag)


class Rush(Order):
    by = models.DateField()


class Late(Order):
    class Meta:
        proxy = True
"""


def _tables(files: dict[str, str]) -> dict[str, list[tuple[str, str, bool, bool, str]]]:
    relations = orm_relations((path, dedent(source)) for path, source in files.items())
    return {
        relation.name: [(f.name, f.data_type, f.nullable, f.primary_key, f.references or "") for f in relation.fields]
        for found in relations.values()
        for relation in found
    }


def test_django_models_declare_the_tables_django_creates_for_them() -> None:
    tables = _tables({
        "project/settings.py": SETTINGS, "crm/apps.py": CRM_APPS, "crm/models.py": CRM_MODELS,
        "shop/models/__init__.py": "from shop.models.core import *\n", "shop/models/core.py": SHOP_MODELS,
        "shop/migrations/0001_initial.py": "from django.db import migrations\nclass Migration(migrations.Migration):\n"
                                           "    class Tag:\n        pass\n",
    })  # fmt: skip
    assert tables["shop_order"] == [
        ("id", "BIGINT", False, True, ""),
        ("created", "TIMESTAMP WITH TIME ZONE", False, False, ""),
        ("ref", "VARCHAR(20)", False, False, ""),
        ("note", "TEXT", True, False, ""),
        ("buyer_id", "INTEGER", False, False, "people_person.id"),
        ("parent_id", "BIGINT", True, False, "shop_order.id"),
        ("parcel_ref", "UUID", False, False, "shop_parcel.code"),
        ("total", "NUMERIC(12, 2)", False, False, ""),
        ("words", "VARCHAR(5)[]", False, False, ""),
    ], "the key Django adds first, then the fields of the abstract base and its own; a foreign key as its column"
    assert tables["labels"] == [("id", "BIGINT", False, True, ""), ("name", "VARCHAR(50)", False, False, "")]
    assert tables["shop_order_tags"] == [
        ("id", "BIGINT", False, True, ""),
        ("order_id", "BIGINT", False, False, "shop_order.id"),
        ("tag_id", "BIGINT", False, False, "labels.id"),
    ], "a many-to-many field is a table of its own"
    assert tables["shop_rush"] == [
        ("order_ptr_id", "BIGINT", False, True, "shop_order.id"),
        ("by", "DATE", False, False, ""),
    ], "the child of a concrete model refers to its parent's row"
    person = [column[0] for column in tables["people_person"]]
    assert person == [
        "id", "password", "last_login", "is_superuser", "username", "first_name", "last_name", "is_staff",
        "is_active", "date_joined", "phone",
    ], "the label of the app's configuration names the table; its auto field is the key; email is removed"  # fmt: skip
    assert tables["people_person"][0] == ("id", "INTEGER", False, True, "")
    assert "people_person_groups" in tables and "people_person_user_permissions" in tables
    assert "auth_user" not in tables, "a swapped user model has no table"
    assert {"auth_group", "auth_permission", "django_content_type", "django_session"} <= set(tables)
    assert "shop_late" not in tables, "a proxy is its parent's table"
    descriptions = {f.name: f.description for r in orm_relations([("crm/models.py", dedent(CRM_MODELS))])[
        "crm/models.py"] for f in r.fields}  # fmt: skip
    assert descriptions["phone"] == "Mobile"


MONITOR_MODELS = """
from django.db import models


class Project(models.Model):
    name = models.CharField(max_length=200)
    owner = models.ForeignKey("auth.User", models.CASCADE)


class Check(models.Model):
    name = models.CharField(max_length=100)
    code = models.UUIDField(unique=True)
    status = models.CharField(max_length=6)
    n_pings = models.IntegerField(default=0)
    project = models.ForeignKey(Project, models.CASCADE)
    tags = models.ManyToManyField("Tag", related_name="checks")

    def ping_count(self):
        return self.ping_set.filter(kind="success").count()

    def lock(self):
        self.status = "paused"
        self.save(update_fields=["status"])


class Ping(models.Model):
    owner = models.ForeignKey(Check, models.CASCADE)
    kind = models.CharField(max_length=6)
    body = models.TextField()


class Tag(models.Model):
    value = models.CharField(max_length=20)
"""
MONITOR_VIEWS = """
from django.db.models import F, Q
from django.shortcuts import get_object_or_404

from hc.api.models import Check, Ping, Project, Tag


def checks(request, project_id):
    project = get_object_or_404(Project, pk=project_id, owner=request.user)
    found = Check.objects.filter(project=project).order_by("-name").values_list("code", "name")
    return list(found)


def ping(request, code):
    check = Check.objects.get(code=code)
    check.ping_set.create(kind="success", body=request.body)
    Check.objects.filter(code=code).update(n_pings=F("n_pings") + 1, status="up")
    check.tags.add(Tag.objects.get(value="hot"))
    check.ping_set.add(Ping.objects.get(body=""))
    return check.name


def search(request):
    hits = Check.objects.filter(Q(name__icontains=request.GET["q"]) | Q(project__name="x"))
    return hits.count()


def remember(request):
    tag, created = Tag.objects.get_or_create(value=request.POST["tag"])
    tag.delete()
    check = Check(name=request.POST["name"], project_id=1)
    check.status = "new"
    check.save()
"""


def _scan(root: Path, files: dict[str, str]) -> ScanResult:
    for relative, source in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")
    return Scanner(ScanConfig(load_plugins=False, infer_cooccurrence=False)).scan(root)


def _uses(result: ScanResult, path: str) -> list[tuple[str, str, str, str, int]]:
    """(statement, table, columns, condition, line) of every use of a table in a module, by line."""
    found = [a for a in result.graph.accesses if a.detector == "django.orm" and a.location.path == path]
    return sorted(
        (a.attributes["statement"], a.dataset.name, a.attributes.get("columns", "*"),
         a.attributes.get("condition_columns", ""), a.location.line)
        for a in found
    )  # fmt: skip


def test_django_queries_read_and_write_the_columns_their_lookups_name(tmp_path: Path) -> None:
    result = _scan(tmp_path, {
        "hc/__init__.py": "", "hc/api/__init__.py": "", "hc/api/models.py": MONITOR_MODELS,
        "hc/front/__init__.py": "", "hc/front/views.py": MONITOR_VIEWS,
    })  # fmt: skip
    uses = [use[:4] for use in _uses(result, "hc/front/views.py")]
    assert ("SELECT", "api_project", "id", "id,owner_id") in uses, "get_object_or_404 is a query; a lookup uses a key"
    assert ("SELECT", "api_check", "code,name", "project_id,name") in uses, "values_list selects some columns"
    assert ("SELECT", "api_check", "name", "code") in uses, "the columns of a row the code reads"
    assert ("INSERT", "api_ping", "kind,body,owner_id", "") in uses, "a related manager sets the foreign key"
    assert ("UPDATE", "api_check", "n_pings,status", "code") in uses, "an update is no read of its own"
    assert ("INSERT", "api_check_tags", "check_id,tag_id", "") in uses, "add() joins rows of a many-to-many field"
    assert ("UPDATE", "api_ping", "owner_id", "") in uses, "add() to the rows of a foreign key sets it"
    assert ("SELECT", "api_project", "name", "name") in uses, "a lookup through a relation reads its table"
    assert ("INSERT", "api_tag", "value", "") in uses, "get_or_create may insert"
    assert ("DELETE", "api_tag", "*", "id") in uses, "the row it returns is deleted by its key"
    assert ("INSERT", "api_check", "name,project_id", "") in uses
    assert ("INSERT", "api_check", "status", "") in uses, "what is set on a new row is inserted"
    assert not any(u[0] == "UPDATE" and u[1] == "api_check" and u[2] == "*" for u in uses), "save() of a new row"
    model_uses = [use[:4] for use in _uses(result, "hc/api/models.py")]
    assert ("SELECT", "api_ping", "owner_id,kind", "owner_id,kind") in model_uses, "self is a row in a model's methods"
    assert ("UPDATE", "api_check", "status", "id") in model_uses
    assert {a.detector for a in result.graph.accesses if a.dataset.name.startswith("api_")} == {"django.orm"}


def test_a_scan_parses_a_module_once_for_its_pre_passes() -> None:
    from lineage_scanner.analysis.code.declarations import PythonModule, shared_parses

    with shared_parses():
        first = PythonModule.parse("app/models.py", MONITOR_MODELS)
        assert PythonModule.parse("app/models.py", MONITOR_MODELS) is first
        assert PythonModule.parse("app/other.py", MONITOR_MODELS) is not first, "a module is its path and content"
    assert PythonModule.parse("app/models.py", MONITOR_MODELS) is not first, "only while the scan reads them"
