"""Rows dependencies give a handler (FastAPI's ``Depends(get_current_user)``) and what of them is returned."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent, indent

import pytest

from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.models import AccessMode
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

MODELS = """
    from sqlalchemy import Column, ForeignKey, Integer, String
    from shop.database import Base


    class User(Base):
        __tablename__ = "users"
        id = Column(Integer, primary_key=True)
        email = Column("email_address", String)
        name = Column(String)
        secret = Column(String)


    class Order(Base):
        __tablename__ = "orders"
        id = Column(Integer, primary_key=True)
        code = Column(String)
        user_id = Column(Integer, ForeignKey("users.id"))
"""
SCHEMAS = """
    from pydantic import BaseModel


    class Person(BaseModel):
        id: int
        email: str


    class UserOut(Person):
        name: str | None = None


    class Session(BaseModel):
        user: Person
        token: str


    class OrderOut(BaseModel):
        code: str
        user_id: int
        email: str
"""
DEPS = """
    from typing import Annotated
    from fastapi import Depends
    from shop.models import User


    def get_db(): ...


    def get_user(db=Depends(get_db)) -> User:
        return db.query(User).first()


    def untyped(db=Depends(get_db)):
        return load(db)


    CurrentUser = Annotated[User, Depends(get_user)]
"""
HEAD = """
from typing import Annotated, Any, Optional
from fastapi import Depends, FastAPI, Security
from shop.deps import CurrentUser, get_db, get_user, untyped
from shop.models import Order, User
from shop.schemas import OrderOut, Person, Session, UserOut

app = FastAPI()


"""
GIVEN = "user: User = Depends(get_user)"
ALL = {("id", "id"), ("email_address", "email"), ("name", "name"), ("secret", "secret")}
PERSON = {("id", "id"), ("email_address", "email")}


def _scan(root: Path, handler: str) -> ScanResult:
    files = {"models": dedent(MODELS), "schemas": dedent(SCHEMAS), "deps": dedent(DEPS), "api": HEAD + handler}
    (root / "shop").mkdir()
    for name, source in {"__init__": "", **files}.items():
        (root / "shop" / f"{name}.py").write_text(source, encoding="utf-8")
    return Scanner(ScanConfig(load_plugins=False, infer_cooccurrence=False)).scan(root)


def _handler(body: str, given: str = GIVEN, route: str = "", method: str = "get", returns: str = "") -> str:
    options = f", {route}" if route else ""
    arrow = f" -> {returns}" if returns else ""
    return f'@app.{method}("/me"{options})\ndef me({given}, db=Depends(get_db)){arrow}:\n' + indent(
        dedent(body), "    "
    )


def _sent(root: Path, handler: str) -> set[tuple[str, str]] | None:
    """The columns of ``users`` in the response (``None``: no flow from it)."""
    flows = [f for f in _scan(root, handler).graph.flows if (f.source.name, f.target.name) == ("users", "me")]
    return {(c.source_column, c.target_column) for f in flows for c in f.columns} if flows else None


@pytest.mark.parametrize(
    "given",
    [
        "user: User = Depends(get_user)",
        "user: User = Security(get_user, scopes=['me'])",
        "user: Optional[User] = Depends(untyped)",
        "user: Annotated[User, Depends(untyped)]",
        "user: CurrentUser",
        "user=Depends(get_user)",
    ],
)
def test_a_row_is_given_by_any_form_of_dependency(tmp_path: Path, given: str) -> None:
    assert _sent(tmp_path, _handler("return user", given, "response_model=Person")) == PERSON


@pytest.mark.parametrize("given", ["user: User", "user=Depends(untyped)", "user: Person = Depends(untyped)"])
def test_what_is_no_row_of_a_dependency_is_not_taken_for_one(tmp_path: Path, given: str) -> None:
    assert _sent(tmp_path, _handler("return user", given, "response_model=Person")) is None


@pytest.mark.parametrize(
    ("body", "route", "columns"),
    [
        ("return user", "", ALL),
        ("return user", "response_model=None", ALL),
        ("return user", "response_model=UserOut", PERSON | {("name", "name")}),
        ("return [user]", "response_model=list[Person]", PERSON),
        ("return user", "response_model=UserOut, response_model_exclude={'email'}", {("id", "id"), ("name", "name")}),
        ("return user", "response_model=UserOut, response_model_include={'email'}", {("email_address", "email")}),
        ("return UserOut(id=1, email=user.email)", "response_model=UserOut", {("email_address", "email")}),
        ("return UserOut(id=1, name=user.email.lower())", "", {("email_address", "name")}),
        ("return UserOut(name=f'{user.name} <{user.email}>')", "", {("email_address", "name"), ("name", "name")}),
        ("return Person.model_validate(user)", "", PERSON),
        ("return Person(**user.__dict__)", "", PERSON),
        ("return user.model_dump(exclude={'secret', 'name'})", "", PERSON),
        ("return user.model_dump(include={'email'})", "", {("email_address", "email")}),
        ("data = Person.model_validate(user)\nreturn data.model_dump()", "", PERSON),
        ("data = {}\ndata['mail'] = user.email\nreturn data", "", {("email_address", "mail")}),
        ("me = user\nreturn {'mail': me.email if me else None}", "", {("email_address", "mail")}),
        ("return {'user': user, 'token': 't'}", "response_model=Session", {("id", "user"), ("email_address", "user")}),
        ("return {'user': {'mail': user.email}}", "", {("email_address", "user")}),
        ("return {'id': user.id, 'secret': user.secret}", "response_model=Person", {("id", "id")}),
        ("return Unknown.model_validate(user)", "", set()),
        ("return user", "response_model=Unknown", set()),
    ],
)  # fmt: skip
def test_the_columns_a_response_has_of_the_row(
    tmp_path: Path, body: str, route: str, columns: set[tuple[str, str]]
) -> None:
    assert _sent(tmp_path, _handler(body, route=route)) == columns, "an empty set: a flow whose columns are not known"


def test_the_return_annotation_is_a_response_model_too(tmp_path: Path) -> None:
    assert _sent(tmp_path, _handler("return user", returns="Person")) == PERSON


@pytest.mark.parametrize(
    "body",
    [
        "check(user)\nreturn {'ok': True}",
        "return {'mine': user.id == 1}",
        "return permissions(user, db)",
        "return db.query(Order).filter(Order.user_id == user.id).all()",
        "user = load(db)\nreturn user",
        "return {'n': [1 for _ in db if user.name]}",
        "def later():\n    return user\nreturn {'n': 1}",
        "if user.secret:\n    raise ValueError(user.email)\nreturn {'n': 1}",
        "return {'orders': user.orders}",
    ],
)
def test_a_row_that_is_only_used_is_not_in_the_response(tmp_path: Path, body: str) -> None:
    assert _sent(tmp_path, _handler(body)) is None


def test_a_change_only_acknowledges(tmp_path: Path) -> None:
    body = "user.name = 'x'\ndb.commit()\nreturn user"
    assert _sent(tmp_path, _handler(body, method="put")) is None


def test_the_read_behind_the_response_is_reported_where_the_handler_is(tmp_path: Path) -> None:
    graph = _scan(tmp_path, _handler("return Person.model_validate(user)")).graph
    (read,) = [a for a in graph.accesses if a.detector == "web.dependency"]
    assert (read.mode, read.dataset.name, read.attributes["columns"]) == (AccessMode.READ, "users", "id,email_address")
    assert (read.location.path, read.attributes["scope"]) == ("shop/api.py", "me")


def test_an_attribute_of_the_given_row_is_of_no_other_table(tmp_path: Path) -> None:
    body = """
        order = db.query(Order).first()
        return OrderOut(code=order.code, user_id=order.user_id, email=user.email)
    """
    flows = {
        f.source.name: {(c.source_column, c.target_column) for c in f.columns}
        for f in _scan(tmp_path, _handler(body, route="response_model=OrderOut")).graph.flows
        if f.target.name == "me"
    }
    assert flows == {"users": {("email_address", "email")}, "orders": {("code", "code"), ("user_id", "user_id")}}
