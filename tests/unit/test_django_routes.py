"""Django's routes: URLconfs, views and the routers of Django REST framework, and what their requests exchange."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

from lineage_scanner.analysis.code.application import ApplicationIndex
from lineage_scanner.analysis.code.route import Route
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.models import DatasetKind
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

SETTINGS = """
ROOT_URLCONF = "site_conf.urls"
INSTALLED_APPS = ["rest_framework", "shop", "blog"]
"""
ROOT = """
from django.urls import include, path, re_path

from blog import urls as blog_urls
from shop import views

urlpatterns = [
    path("api/v1/", include("shop.urls")),
    path("blog/", include(blog_urls)),
    re_path(r"^ping/(?P<code>[0-9a-f-]+)/$", views.ping),
]
"""
SHOP_MODELS = """
from django.db import models


class Product(models.Model):
    name = models.CharField(max_length=80)
    price = models.DecimalField(max_digits=10, decimal_places=2)
    secret = models.CharField(max_length=20)
    created = models.DateTimeField(auto_now_add=True)


class Order(models.Model):
    code = models.UUIDField(unique=True)
    product = models.ForeignKey(Product, on_delete=models.CASCADE)
    quantity = models.IntegerField()


class Customer(models.Model):
    email = models.EmailField()
    name = models.CharField(max_length=80)
    last_ping = models.DateTimeField(null=True)
"""
SERIALIZERS = """
from rest_framework import serializers

from shop.models import Customer, Order, Product


class ProductSerializer(serializers.ModelSerializer):
    class Meta:
        model = Product
        fields = ["id", "name", "price", "secret", "created"]
        read_only_fields = ["created"]
        extra_kwargs = {"secret": {"write_only": True}}


class OrderSerializer(serializers.ModelSerializer):
    total = serializers.SerializerMethodField()

    class Meta:
        model = Order
        fields = "__all__"


class CustomerSerializer(serializers.ModelSerializer):
    class Meta:
        model = Customer
        exclude = ["last_ping"]
"""
SHOP_VIEWS = """
from django.http import JsonResponse
from rest_framework import generics, viewsets
from rest_framework.decorators import action, api_view
from rest_framework.response import Response
from rest_framework.views import APIView

from shop.models import Customer, Order, Product
from shop.serializers import CustomerSerializer, OrderSerializer, ProductSerializer


class ProductViewSet(viewsets.ModelViewSet):
    \"\"\"Products of the shop.\"\"\"

    queryset = Product.objects.all()
    serializer_class = ProductSerializer

    @action(detail=True, methods=["post"], url_path="discount")
    def apply_discount(self, request, pk=None):
        product = self.get_object()
        product.price = product.price * 9 / 10
        product.save(update_fields=["price"])
        return Response({"price": product.price})


class OrderViewSet(viewsets.ReadOnlyModelViewSet):
    queryset = Order.objects.all()
    serializer_class = OrderSerializer
    lookup_field = "code"


class CustomerList(generics.ListCreateAPIView):
    queryset = Customer.objects.all()
    serializer_class = CustomerSerializer


class CustomerDetail(APIView):
    def get(self, request, pk):
        return Response(CustomerSerializer(Customer.objects.get(pk=pk)).data)

    def patch(self, request, pk):
        serializer = CustomerSerializer(Customer.objects.get(pk=pk), data=request.data, partial=True)
        serializer.is_valid(raise_exception=True)
        serializer.save()
        return Response(serializer.data)


@api_view(["GET", "POST"])
def bulk(request):
    return Response({"count": Product.objects.count()})


def ping(request, code):
    customer = Customer.objects.get(email=code)
    return JsonResponse({"ok": True, "name": customer.name})
"""
SHOP_URLS = """
from django.urls import include, path
from rest_framework.routers import DefaultRouter

from shop import views

router = DefaultRouter()
router.register("products", views.ProductViewSet)
router.register(r"orders", views.OrderViewSet, basename="order")

urlpatterns = [
    path("customers/", views.CustomerList.as_view()),
    path("customers/<int:pk>/", views.CustomerDetail.as_view()),
    path("bulk/", views.bulk),
    path("", include(router.urls)),
]
"""
BLOG_MODELS = """
from django.db import models


class Post(models.Model):
    title = models.CharField(max_length=200)
    slug = models.SlugField(unique=True)
    body = models.TextField()
    likes = models.IntegerField(default=0)
"""
BLOG_FORMS = """
from django import forms

from blog.models import Post


class Titled(forms.Form):
    title = forms.CharField(max_length=200)


class RenameForm(Titled):
    slug = forms.SlugField()


class PostForm(forms.ModelForm):
    class Meta:
        model = Post
        fields = ["title", "body"]
"""
BLOG_VIEWS = """
from django.shortcuts import redirect, render
from django.views.decorators.http import require_POST
from django.views.generic import CreateView, DetailView, ListView, UpdateView

from blog.forms import PostForm, RenameForm
from blog.models import Post


class PostList(ListView):
    model = Post


class PostDetail(DetailView):
    model = Post


class PostCreate(CreateView):
    model = Post
    fields = ["title", "slug", "body"]


class PostUpdate(UpdateView):
    model = Post
    form_class = PostForm


def _post(pk) -> Post:
    return Post.objects.get(pk=pk)


@require_POST
def rename(request, pk):
    form = RenameForm(request.POST)
    if form.is_valid():
        post = _post(pk)
        post.title = form.cleaned_data["title"]
        post.slug = form.cleaned_data["slug"]
        post.save(update_fields=["title", "slug"])
    return redirect("blog:list")


def edit(request, pk):
    form = PostForm(request.POST or None, instance=_post(pk))
    if request.method == "POST" and form.is_valid():
        form.save()
        return redirect("blog:list")
    return render(request, "blog/edit.html", {"form": form})


def search(request):
    found = Post.objects.filter(title__icontains=request.GET.get("q", ""))
    return render(request, "blog/search.html", {"posts": found})


def likes(request, slug):
    return _likes(Post.objects.get(slug=slug), request.POST)


def _likes(post, data):
    post.likes = int(data["likes"])
    post.save()
    return redirect("blog:list")
"""
BLOG_URLS = """
from django.urls import path

from blog import views

app_name = "blog"
urlpatterns = [
    path("", views.PostList.as_view(), name="list"),
    path("<int:pk>/", views.PostDetail.as_view()),
    path("new/", views.PostCreate.as_view()),
    path("<int:pk>/update/", views.PostUpdate.as_view()),
]
urlpatterns += [
    path("<int:pk>/rename/", views.rename),
    path("<int:pk>/edit/", views.edit),
    path("search/", views.search),
    path("<slug:slug>/likes/", views.likes),
]
"""
PROJECT = {
    "site_conf/__init__.py": "",
    "site_conf/settings.py": SETTINGS,
    "site_conf/urls.py": ROOT,
    "shop/__init__.py": "",
    "shop/models.py": SHOP_MODELS,
    "shop/serializers.py": SERIALIZERS,
    "shop/views.py": SHOP_VIEWS,
    "shop/urls.py": SHOP_URLS,
    "blog/__init__.py": "",
    "blog/models.py": BLOG_MODELS,
    "blog/forms.py": BLOG_FORMS,
    "blog/views.py": BLOG_VIEWS,
    "blog/urls.py": BLOG_URLS,
}


def _routes(files: dict[str, str]) -> dict[tuple[str, tuple[str, ...]], Route]:
    sources = [(path, dedent(source).lstrip()) for path, source in files.items()]
    index = ApplicationIndex.build(sources, list(files))
    return {(route.path, route.methods): route for route in index.entries[1]}


def _names(fields: tuple[object, ...]) -> list[str]:
    return [getattr(f, "name") for f in fields]  # noqa: B009 - SchemaField


def _scan(root: Path, files: dict[str, str]) -> ScanResult:
    for relative, source in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")
    return Scanner(ScanConfig(load_plugins=False, infer_cooccurrence=False)).scan(root)


def _flows(result: ScanResult) -> dict[tuple[str, str, str], list[str]]:
    """(source, target, handler) -> ``column>attribute`` of the flows between endpoints and tables."""
    found: dict[tuple[str, str, str], list[str]] = {}
    for flow in result.graph.flows:
        if {flow.source.kind, flow.target.kind} == {DatasetKind.API, DatasetKind.TABLE}:
            columns = [f"{c.source_column}>{c.target_column}" for c in flow.columns]
            found[(f"/{flow.source.name}" if flow.source.kind is DatasetKind.API else flow.source.name,
                   f"/{flow.target.name}" if flow.target.kind is DatasetKind.API else flow.target.name,
                   flow.scope)] = columns  # fmt: skip
    return found


def test_routes_are_those_the_urlconfs_include_from_the_root_with_their_prefixes() -> None:
    routes = _routes(PROJECT)
    assert sorted({path for path, _ in routes}) == [
        "/api/v1/bulk", "/api/v1/customers", "/api/v1/customers/{pk}", "/api/v1/orders", "/api/v1/orders/{code}",
        "/api/v1/products", "/api/v1/products/{pk}", "/api/v1/products/{pk}/discount", "/blog", "/blog/new",
        "/blog/search", "/blog/{pk}", "/blog/{pk}/edit", "/blog/{pk}/rename", "/blog/{pk}/update", "/blog/{slug}/likes",
        "/ping/{code}",
    ], "as Django 6.1 and DRF 3.18 resolve them, without the format suffixes and the API root of a router"  # fmt: skip
    ping = routes[("/ping/{code}", ("GET",))]
    assert ping.function == "shop.views.ping" and _names(ping.response) == ["ok", "name"]
    assert ("/blog/{pk}/rename", ("POST",)) in routes, "require_POST"
    assert ("/api/v1/bulk", ("GET", "POST")) in routes, "api_view"
    assert ("/blog/{pk}/edit", ("GET", "POST")) in routes, "the methods the body tells apart"


def test_a_router_routes_the_actions_of_a_viewset_and_the_framework_does_those_the_code_base_does_not() -> None:
    routes = _routes(PROJECT)
    listed = routes[("/api/v1/products", ("GET",))]
    assert (listed.function, listed.model, listed.statement) == (
        "shop.views.ProductViewSet.list", "shop.models.Product", "SELECT",
    )  # fmt: skip
    assert listed.summary == "Products of the shop."
    assert _names(listed.response) == ["id", "name", "price", "created"], "secret is write only"
    created = routes[("/api/v1/products", ("POST",))]
    assert created.statement == "INSERT" and _names(created.request) == ["name", "price", "secret"]
    updated = routes[("/api/v1/products/{pk}", ("PUT", "PATCH"))]
    assert updated.statement == "UPDATE", "update and partial_update are one handler of the statement"
    assert routes[("/api/v1/products/{pk}", ("DELETE",))].statement == "DELETE"
    discount = routes[("/api/v1/products/{pk}/discount", ("POST",))]
    assert discount.statement == "" and discount.model == "shop.models.Product", "an @action the code base writes"
    order = routes[("/api/v1/orders/{code}", ("GET",))]
    assert [(f.name, f.data_type) for f in order.parameters] == [("code", "uuid")], "the lookup_field"
    assert _names(order.response) == ["id", "total", "code", "quantity", "product"], "pk, declared, fields, keys"
    assert ("/api/v1/orders", ("POST",)) not in routes, "a read-only viewset creates nothing"


def test_generic_views_of_django_render_what_they_read_and_redirect_once_written() -> None:
    routes = _routes(PROJECT)
    assert _names(routes[("/blog", ("GET",))].response) == ["id", "title", "slug", "body", "likes"]
    created = routes[("/blog/new", ("POST", "PUT"))]
    assert created.statement == "INSERT" and _names(created.request) == ["title", "slug", "body"]
    assert not created.response
    updated = routes[("/blog/{pk}/update", ("POST", "PUT"))]
    assert updated.statement == "UPDATE" and _names(updated.request) == ["title", "body"], "its form_class"


def test_what_views_are_sent_are_their_forms_serializers_and_the_keys_they_read_of_the_body() -> None:
    routes = _routes(PROJECT)
    assert _names(routes[("/blog/{pk}/rename", ("POST",))].request) == ["title", "slug"], "the fields of bases first"
    edit = routes[("/blog/{pk}/edit", ("GET", "POST"))]
    assert _names(edit.request) == ["title", "body"], "a ModelForm's Meta.fields"
    assert [(s.model, s.statement) for s in edit.saves] == [("blog.models.Post", "UPDATE")], "form.save(), instance"
    assert _names(routes[("/blog/search", ("GET",))].parameters) == ["q"], "request.GET is the query"
    assert _names(routes[("/blog/{slug}/likes", ("GET", "POST"))].request) == ["likes"], "where the body is handed"
    patch = routes[("/api/v1/customers/{pk}", ("PATCH",))]
    assert _names(patch.request) == ["email", "name"] and _names(patch.response) == ["id", "email", "name"]
    assert [s.statement for s in patch.saves] == ["UPDATE"], "a serializer given a row and the request's data"


def test_requests_are_linked_to_the_columns_their_views_read_and_write(tmp_path: Path) -> None:
    flows = _flows(_scan(tmp_path, PROJECT))
    assert flows[("shop_order", "/api/v1/orders", "OrderViewSet.list")] == [
        "id>id", "code>code", "quantity>quantity", "product_id>product",
    ], "a serializer's field is the column of its name: product is product_id"  # fmt: skip
    assert flows[("/api/v1/products", "shop_product", "ProductViewSet.create")] == [
        "name>name", "price>price", "secret>secret",
    ]  # fmt: skip
    assert flows[("/blog/{pk}/rename", "blog_post", "rename")] == ["title>title", "slug>slug"]
    assert flows[("/blog/{pk}/edit", "blog_post", "edit")] == ["title>title", "body>body"], "what the form saves"
    assert flows[("/api/v1/customers/{pk}", "shop_customer", "CustomerDetail.patch")] == ["email>email", "name>name"]
    assert flows[("shop_customer", "/api/v1/customers/{pk}", "CustomerDetail.get")] == [
        "id>id", "email>email", "name>name",
    ]  # fmt: skip
    assert ("/api/v1/products/{pk}", "shop_product", "ProductViewSet.destroy") not in flows, "a delete moves nothing"


def test_in_a_method_of_a_view_self_get_object_is_a_row_of_its_model(tmp_path: Path) -> None:
    result = _scan(tmp_path, PROJECT)
    uses = sorted(
        (a.attributes["statement"], a.attributes.get("columns", ""), a.attributes.get("condition_columns", ""))
        for a in result.graph.accesses
        if a.detector == "django.orm" and a.attributes.get("scope") == "ProductViewSet.apply_discount"
    )
    assert ("SELECT", "price", "id") in uses, "the row the request names: by the route's lookup, pk"
    assert ("UPDATE", "price", "id") in uses


def test_a_row_a_function_is_annotated_to_return_is_a_row_of_its_model(tmp_path: Path) -> None:
    result = _scan(tmp_path, PROJECT)
    updates = {
        a.attributes.get("columns")
        for a in result.graph.accesses
        if a.detector == "django.orm" and a.attributes.get("scope") == "rename" and a.mode.writes
    }
    assert "title,slug" in updates, "post = _post(pk), annotated -> Post"


def test_a_command_of_manage_py_is_a_process_that_runs_by_itself(tmp_path: Path) -> None:
    files = {
        **PROJECT,
        "shop/management/__init__.py": "",
        "shop/management/commands/__init__.py": "",
        "shop/management/commands/prune.py": """
            from django.core.management.base import BaseCommand

            from shop.models import Customer


            class Command(BaseCommand):
                def handle(self, *args, **options):
                    Customer.objects.filter(last_ping__isnull=True).delete()
        """,
        "shop/management/commands/_helpers.py": "class Command:\n    pass\n",
    }
    jobs = {job.name: job.entry_point for job in _scan(tmp_path, files).graph.jobs.values()}
    assert jobs["shop/management/commands/prune.py"] is True
    assert jobs.get("shop/management/commands/_helpers.py") is not True, "a module starting with _ is no command"
    assert jobs["shop/views.py"] is False


SHARED = {
    "src/core/settings.py": 'ROOT_URLCONF = "core.urls"\nBASE_PATH = ""\n',
    "src/core/__init__.py": "",
    "src/core/urls.py": """
        from django.conf import settings
        from django.urls import include, path

        _patterns = [path("api/inventory/", include("inventory.api.urls"))]
        urlpatterns = [path(settings.BASE_PATH, include(_patterns))]
    """,
    "src/core/mixins.py": """
        from rest_framework.response import Response


        class AuditedMixin:
            def list(self, request, *args, **kwargs):
                if "export" in request.GET:
                    return Response(status=204)
                return super().list(request, *args, **kwargs)
    """,
    "src/inventory/__init__.py": "",
    "src/inventory/models/__init__.py": "from .sites import *\n",
    "src/inventory/models/sites.py": """
        from django.db import models

        __all__ = ("Rack", "Site")


        class Site(models.Model):
            name = models.CharField(max_length=80)


        class Rack(models.Model):
            site = models.ForeignKey(Site, on_delete=models.CASCADE)
            name = models.CharField(max_length=80)
    """,
    "src/inventory/api/__init__.py": "",
    "src/inventory/api/serializers.py": """
        from rest_framework import serializers

        from inventory.models import Rack, Site


        class SiteSerializer(serializers.ModelSerializer):
            class Meta:
                model = Site
                fields = ["id", "name"]


        class RackSerializer(serializers.ModelSerializer):
            class Meta:
                model = Rack
                fields = ["id", "site", "name"]
    """,
    "src/inventory/api/views.py": """
        from rest_framework.viewsets import ModelViewSet

        from core.mixins import AuditedMixin
        from inventory.models import *

        from . import serializers


        class SiteViewSet(AuditedMixin, ModelViewSet):
            queryset = Site.objects.all()
            serializer_class = serializers.SiteSerializer


        class RackViewSet(AuditedMixin, ModelViewSet):
            queryset = Rack.objects.all()
            serializer_class = serializers.RackSerializer
    """,
    "src/inventory/api/urls.py": """
        from rest_framework.routers import DefaultRouter

        from . import views

        router = DefaultRouter()
        router.register("sites", views.SiteViewSet)
        router.register("racks", views.RackViewSet)
        urlpatterns = router.urls
    """,
}


def test_a_method_views_share_that_runs_the_action_of_the_framework_runs_it_on_the_model_of_each_view(
    tmp_path: Path,
) -> None:
    routes = _routes(SHARED)
    sites, racks = routes[("/api/inventory/sites", ("GET",))], routes[("/api/inventory/racks", ("GET",))]
    assert (sites.function, sites.model, sites.statement) == (
        "src.core.mixins.AuditedMixin.list", "src.inventory.models.sites.Site", "SELECT",
    ), "include() and ROOT_URLCONF name modules from the folder of manage.py; models come with import *"  # fmt: skip
    assert (racks.model, _names(racks.response)) == ("src.inventory.models.sites.Rack", ["id", "site", "name"])
    flows = _flows(_scan(tmp_path, SHARED))
    assert flows[("inventory_site", "/api/inventory/sites", "AuditedMixin.list")] == ["id>id", "name>name"]
    assert flows[("inventory_rack", "/api/inventory/racks", "AuditedMixin.list")] == [
        "id>id", "site_id>site", "name>name",
    ], "each route reads the table of its view, through the one method"  # fmt: skip
    assert ("inventory_site", "/api/inventory/racks", "AuditedMixin.list") not in flows
