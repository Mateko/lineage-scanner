"""Web applications: ORM models, routes and what their handlers do to tables, through the real pipeline."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from lineage_scanner.analysis.code.application import ApplicationIndex
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.models import Access, AccessMode
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

MODELS = """
    from sqlalchemy import Column, ForeignKey, Integer, String
    from app.database import Base


    class Keyed:
        id = Column(Integer, primary_key=True)


    class User(Keyed, Base):
        __tablename__ = "users"
        name = Column(String(100))
        mail = Column("email", String(255))


    class Order(Keyed, Base):
        __tablename__ = "orders"
        user_id = Column(Integer, ForeignKey("users.id"))
        status = Column(String(20))
"""
MAIN = """
    from fastapi import FastAPI
    from app.api import api_router

    app = FastAPI()
    app.include_router(api_router, prefix="/api")
"""
API = """
    from fastapi import APIRouter
    from app.api import users

    api_router = APIRouter()
    api_router.include_router(users.router, prefix="/orgs/{org_id}")
"""


def _scan(root: Path, files: dict[str, str], **config: object) -> ScanResult:
    for relative, source in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")
    settings = ScanConfig(load_plugins=False, infer_cooccurrence=False, **config)  # type: ignore[arg-type]
    return Scanner(settings).scan(root)


def _app(root: Path, handlers: str, **files: str) -> ScanResult:
    header = """
    from fastapi import APIRouter, Depends
    from sqlalchemy import delete, func, insert, select, update
    from sqlalchemy.orm import Session, aliased
    from app.models import Order, User
    from app import service

    router = APIRouter(prefix="/users")
    """
    extra = {f"app/{name}.py": source for name, source in files.items()}
    return _scan(root, {
        "app/__init__.py": "", "app/main.py": MAIN, "app/api/__init__.py": API, "app/models/core.py": MODELS,
        "app/models/__init__.py": "from app.models.core import Order, User\n",
        "app/api/users.py": dedent(header) + dedent(handlers), **extra,
    })  # fmt: skip


def _uses(result: ScanResult, path: str = "app/api/users.py") -> list[tuple[str, str, str, str]]:
    """(statement, table, columns, condition) of every use of a table in a module, in order."""
    found: list[Access] = [
        a for a in result.graph.accesses if a.detector == "sqlalchemy.orm" and a.location.path == path
    ]
    return [(a.attributes["statement"], a.dataset.name, a.attributes.get("columns", "*"),
             a.attributes.get("condition_columns", "")) for a in found]  # fmt: skip


def _flows(result: ScanResult) -> set[tuple[str, str, str]]:
    return {(f.source.name, f.target.name, f.scope) for f in result.graph.flows}


def test_the_index_composes_routes_with_the_prefixes_they_are_mounted_under() -> None:
    sources = [
        ("app/main.py", dedent(MAIN)),
        ("app/api/__init__.py", dedent(API)),
        ("app/api/users.py", dedent("""
            from fastapi import APIRouter, Depends
            router = APIRouter(prefix="/users")

            @router.get("/{user_id:int}")
            def read(user_id: int, q: str = "", db: Session = Depends(get_db), me: CurrentUserDep = None): ...

            @router.api_route("", methods=["POST", "PUT"])
            async def write(data: UserIn): ...

            @router.on_event("startup")
            def start(): ...
        """)),
        ("broken.py", "from fastapi import APIRouter\ndef ("),
    ]  # fmt: skip
    index = ApplicationIndex.build(sources, [path for path, _ in sources])
    read, write = index.routes("app.api.users")
    assert (read.function, read.methods, read.path) == (
        "app.api.users.read",
        ("GET",),
        "/api/orgs/{org_id}/users/{user_id}",
    )
    assert read.inputs == ("user_id", "q"), "a dependency is no input of the request"
    assert (write.methods, write.path, write.inputs) == (("POST", "PUT"), "/api/orgs/{org_id}/users", ("data",))
    assert index.routes("app.api") == ()


def test_flask_blueprints_are_routers() -> None:
    sources = [
        ("web/app.py", ("from flask import Flask\nfrom web.shop import bp\napp = Flask(__name__)\n"
                       "app.register_blueprint(bp, url_prefix='/shop')\n")),
        ("web/shop.py", ("from flask import Blueprint\nbp = Blueprint('shop', __name__)\n"
                        "@bp.route('/items/<int:item_id>', methods=['GET', 'DELETE'])\ndef item(item_id): ...\n")),
    ]  # fmt: skip
    (route,) = ApplicationIndex.build(sources, [path for path, _ in sources]).routes("web.shop")
    assert (route.path, route.methods) == ("/shop/items/{item_id}", ("GET", "DELETE"))


def test_the_prefix_a_blueprint_is_registered_with_replaces_its_own_and_nested_ones_add_up() -> None:
    source = """
        from flask import Blueprint, Flask

        own = Blueprint("own", __name__, url_prefix="/own")
        child = Blueprint("child", __name__, url_prefix="/child")
        parent = Blueprint("parent", __name__, url_prefix="/parent")

        @own.route("/y")
        def y(): ...

        @child.get("/x")
        def x(): ...

        parent.register_blueprint(child)
        app = Flask(__name__)
        app.register_blueprint(parent)
        app.register_blueprint(own, url_prefix="/given")
    """
    index = ApplicationIndex.build([("web.py", dedent(source))], ["web.py"])
    assert {r.path for r in index.routes("web")} == {"/given/y", "/parent/child/x"}, "as Flask 3 serves them"


def test_a_model_is_found_through_the_package_that_re_exports_it() -> None:
    sources = [("app/models/core.py", dedent(MODELS)), ("app/models/__init__.py", "from app.models.core import User\n")]
    index = ApplicationIndex.build(sources, [*(path for path, _ in sources), "app/api.py"])
    model = index.model("app.models.User", "app.api")
    assert model is not None
    assert (model.table, model.column("mail"), model.column("id"), model.key) == ("users", "email", "id", ("id",))
    assert model.column("orders") is None, "a relationship is no column"
    assert index.model("app.models.Missing", "app.api") is None and index.model("os.path", "app.api") is None


def test_queries_are_one_use_of_the_columns_the_code_names(tmp_path: Path) -> None:
    result = _app(
        tmp_path,
        """
    def names(db):
        return db.query(User.name).filter(User.id == 1).order_by(User.mail).all()

    def exists(db, user_id):
        if not db.query(User).filter_by(id=user_id).first():
            raise LookupError

    def label(db):
        user = db.query(User).filter(User.id == 1).first()
        return user.name + user.mail

    def rows(db):
        q = db.query(User).join(Order, Order.user_id == User.id)
        q = q.filter(Order.status == "open")
        return q.all()

    def fetch(db):
        return db.get(User, 1)

    def other(client):
        return client.query("select * from legacy.users").delete()
    """,
    )
    assert _uses(result) == [
        ("SELECT", "users", "name", "id,email"),
        ("SELECT", "users", "id", "id"),
        ("SELECT", "users", "email,name", "id"),
        ("SELECT", "orders", "user_id", "user_id"),
        ("SELECT", "users", "*", "id"),
        ("SELECT", "orders", "status", "status"),
        ("SELECT", "users", "*", ""),
    ]
    assert not [d for d in result.graph.datasets.values() if d.is_dynamic], "a query of a model is explained"
    assert "warehouse://legacy.users" in result.graph.datasets, "any other query is read as before"


def test_columns_inside_functions_and_of_aliases_are_columns_of_their_model(tmp_path: Path) -> None:
    result = _app(
        tmp_path,
        """
    def count(db):
        return db.query(func.count(func.distinct(Order.user_id))).filter(Order.status == "open").scalar()

    def by_mail(db, mail):
        return db.query(User.id).filter(func.lower(User.mail) == mail.strip().lower()).scalar()

    def buyers(db):
        return db.query(User.name).filter(User.id.in_(select(Order.user_id))).all()

    def pairs(db):
        left, right = aliased(User), aliased(User)
        return db.query(left.id, right.mail).all()

    def unrelated(db):
        left = make()
        return db.query(Order.id, left.mail).all()
    """,
    )
    assert _uses(result) == [
        ("SELECT", "orders", "user_id", "status"),
        ("SELECT", "users", "id", "email"),
        ("SELECT", "orders", "user_id", ""),  # a query in a filter is one of its own
        ("SELECT", "users", "name", "id"),
        ("SELECT", "users", "id,email", ""),
        ("SELECT", "orders", "id", ""),
    ]
    assert not [d for d in result.graph.datasets.values() if d.is_dynamic]


def test_inserts_updates_and_deletes(tmp_path: Path) -> None:
    result = _app(
        tmp_path,
        """
    def write(db, values):
        db.add(User(name="x", mail="y"))
        db.add(Order(status="new", **values))
        user = db.query(User).filter(User.id == 1).first()
        user.mail = "z"
        db.delete(user)
        db.query(Order).filter(Order.status == "old").update({Order.status: "done", "user_id": 1})
        db.query(Order).filter(Order.user_id == 1).delete()

    def core(db):
        db.execute(insert(User).values(name="x"))
        db.execute(update(User).where(User.id == 1).values(mail="y"))
        statement = delete(Order).where(Order.status == "old")
        db.execute(statement)
        db.scalars(select(User).where(User.name == "x")).first()

    def rename(user: User, name):
        user.name = name
        setattr(user, "mail", name)
    """,
    )
    writes = [u for u in _uses(result) if u[0] != "SELECT"]
    assert writes == [
        ("INSERT", "users", "name,email", ""), ("INSERT", "orders", "*", ""),
        ("UPDATE", "users", "email", ""), ("DELETE", "users", "*", ""),
        ("UPDATE", "orders", "status,user_id", "status"), ("DELETE", "orders", "*", "user_id"),
        ("INSERT", "users", "name", ""), ("UPDATE", "users", "email", "id"), ("DELETE", "orders", "*", "status"),
        ("UPDATE", "users", "name", ""), ("UPDATE", "users", "email", ""),
    ]  # fmt: skip
    assert _flows(result) == set(), "rows written after others are read are no copies of them"


SERVICE = """
    from app.models import Order, User


    def open_orders(db, user_id):
        found = []
        for order in db.query(Order).filter(Order.user_id == user_id).all():
            found.append({"id": order.id, "status": order.status})
        return found


    def place(db, user_id, status):
        db.add(Order(user_id=user_id, status=status))
"""
HANDLERS = """
    @router.get("")
    def list_users(org_id: int, db: Session = Depends(get_db), me: User = Depends(current_user)):
        if not db.query(Order.id).filter(Order.user_id == me.id).first():
            raise PermissionError
        return db.query(User).all()

    @router.get("/{user_id}/orders")
    def list_orders(user_id: int, db: Session = Depends(get_db)):
        return service.open_orders(db, user_id)

    @router.post("/{user_id}/orders")
    def place_order(user_id: int, data: OrderIn, db: Session = Depends(get_db)):
        service.place(db, user_id, data.status)
        db.commit()
        return db.query(User).filter(User.id == user_id).first()

    @router.delete("/{user_id}")
    def remove(user_id: int, db: Session = Depends(get_db)):
        db.query(User).filter(User.id == user_id).delete()
        return {"ok": True}
"""


def test_endpoints_are_linked_to_the_tables_their_handlers_use_through_services_too(tmp_path: Path) -> None:
    result = _app(tmp_path, HANDLERS, service=SERVICE)
    users = "api/orgs/{org_id}/users"
    assert _flows(result) == {
        ("users", users, "list_users"),
        ("orders", f"{users}/{{user_id}}/orders", "list_orders"),
        (f"{users}/{{user_id}}/orders", "orders", "place_order"),
        (f"{users}/{{user_id}}", "users", "remove"),
    }, "what is only checked, and what a change returns, is no flow"
    served = {(a.dataset.name, a.attributes["http_method"]) for a in result.graph.accesses if a.detector == "web.route"}
    assert served == {
        (users, "GET"), (f"{users}/{{user_id}}/orders", "GET"), (f"{users}/{{user_id}}/orders", "POST"),
        (f"{users}/{{user_id}}", "DELETE"),
    }  # fmt: skip
    assert all(a.mode is AccessMode.REFERENCE for a in result.graph.accesses if a.detector == "web.route")


def test_parallel_and_sequential_scans_of_an_application_agree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    first = _app(tmp_path, HANDLERS, service=SERVICE)
    monkeypatch.setattr("lineage_scanner.pipeline.scanner._PARALLEL_THRESHOLD", 1)
    second = Scanner(ScanConfig(load_plugins=False, infer_cooccurrence=False, workers=2)).scan(tmp_path)
    assert (first.graph.accesses, first.graph.flows) == (second.graph.accesses, second.graph.flows)


def test_a_renamed_table_or_prefix_re_extracts_the_files_that_use_it(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", {"cache": True, "cache_dir": tmp_path / "cache"}
    _app(root, HANDLERS, service=SERVICE)

    def rescan(**files: str) -> ScanResult:
        return _scan(root, {f"app/{name}.py": source for name, source in files.items()}, **cache)

    cold = rescan()
    warm = rescan()
    assert warm.cache is not None and (warm.cache.extracted, warm.graph.flows) == (0, cold.graph.flows)
    renamed = rescan(**{"models/core": MODELS.replace('"orders"', '"purchases"')})
    assert renamed.cache is not None and renamed.cache.extracted == 3, "the model, the service and the handlers"
    assert "warehouse://purchases" in renamed.graph.datasets and "warehouse://orders" not in renamed.graph.datasets
    moved = rescan(main=MAIN.replace("/api", "/v2"))
    assert moved.cache is not None and moved.cache.extracted == 2, "the mount and the handlers"
    assert {f.target.name for f in moved.graph.flows if f.scope == "list_users"} == {"v2/orgs/{org_id}/users"}


SQLMODEL_MODELS = """
    import uuid
    from sqlmodel import Field, SQLModel


    class ItemBase(SQLModel):
        title: str = Field(max_length=255)
        description: str | None = Field(default=None, max_length=255)


    class ItemCreate(ItemBase):
        pass


    class Item(ItemBase, table=True):
        id: uuid.UUID = Field(default_factory=uuid.uuid4, primary_key=True)
        owner_id: uuid.UUID = Field(foreign_key="user.id")


    class ItemPublic(ItemBase):
        id: uuid.UUID


    class ItemsPublic(SQLModel):
        data: list[ItemPublic]
        count: int
"""
SQLMODEL_DEPS = """
    from typing import Annotated
    from fastapi import Depends
    from sqlmodel import Session

    SessionDep = Annotated[Session, Depends(get_db)]
    CurrentUser = Annotated[User, Depends(get_current_user)]
"""
SQLMODEL_ROUTES = """
    import uuid
    from typing import Any
    from fastapi import APIRouter
    from sqlmodel import func, select
    from app.deps import CurrentUser, SessionDep
    from app.models import Item, ItemCreate, ItemPublic, ItemsPublic

    router = APIRouter(prefix="/items")


    @router.get("/", response_model=ItemsPublic)
    def read_items(session: SessionDep, current_user: CurrentUser, skip: int = 0) -> Any:
        count = session.exec(select(func.count()).select_from(Item)).one()
        items = session.exec(select(Item).where(Item.owner_id == current_user.id).offset(skip)).all()
        return ItemsPublic(data=[ItemPublic.model_validate(item) for item in items], count=count)


    @router.post("/", response_model=ItemPublic)
    def create_item(*, session: SessionDep, current_user: CurrentUser, item_in: ItemCreate) -> Any:
        item = Item.model_validate(item_in, update={"owner_id": current_user.id})
        session.add(item)
        session.commit()
        return item


    @router.put("/{id}", response_model=ItemPublic)
    def update_item(*, session: SessionDep, id: uuid.UUID, item_in: ItemCreate) -> Any:
        item = session.get(Item, id)
        item.sqlmodel_update(item_in.model_dump(exclude_unset=True))
        session.add(item)
        session.commit()
        return item
"""


def test_a_sqlmodel_application_reads_and_writes_the_tables_of_its_models(tmp_path: Path) -> None:
    result = _scan(tmp_path, {
        "app/__init__.py": "", "app/models.py": SQLMODEL_MODELS, "app/deps.py": SQLMODEL_DEPS,
        "app/routes.py": SQLMODEL_ROUTES,
    })  # fmt: skip
    assert _uses(result, "app/routes.py") == [
        ("SELECT", "item", "id", ""), ("SELECT", "item", "*", "owner_id"), ("INSERT", "item", "*", ""),
        ("SELECT", "item", "*", ""), ("UPDATE", "item", "*", ""),
    ], "a count is a use of the rows, not of their columns"  # fmt: skip
    assert _flows(result) == {
        ("item", "items", "read_items"), ("items", "item", "create_item"), ("items/{id}", "item", "update_item"),
    }  # fmt: skip
    columns = {f.scope: {(c.source_column, c.target_column) for c in f.columns} for f in result.graph.flows}
    assert columns["read_items"] >= {("title", "title"), ("description", "description"), ("id", "id")}
    routes = {r.function: r for r in ApplicationIndex.build(
        [(p, (tmp_path / p).read_text()) for p in ("app/models.py", "app/deps.py", "app/routes.py")],
        ["app/__init__.py", "app/models.py", "app/deps.py", "app/routes.py"],
    ).routes("app.routes")}  # fmt: skip
    assert routes["app.routes.read_items"].inputs == ("skip",), "a dependency declared in another module is none"
    assert [f.name for f in routes["app.routes.create_item"].request] == ["title", "description"]
