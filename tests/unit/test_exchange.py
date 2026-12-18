"""The attributes of an API, read from the code that serves it, and the columns its handlers exchange with tables."""

from __future__ import annotations

import ast
from pathlib import Path
from textwrap import dedent

from lineage_scanner.analysis.code.payload_models import returned_keys
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.models import ColumnMapping
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

FILES = {
    "shop/__init__.py": "",
    "shop/models.py": """
        from sqlalchemy import Boolean, Column, DateTime, ForeignKey, Integer, String
        from shop.database import Base


        class User(Base):
            __tablename__ = "users"
            id = Column(Integer, primary_key=True)
            name = Column(String(100))


        class Order(Base):
            __tablename__ = "orders"
            id = Column(Integer, primary_key=True)
            user_id = Column(Integer, ForeignKey("users.id"))
            code = Column(String(20))
            status = Column(String(20))
            placed_at = Column(DateTime)


        class OrderLine(Base):
            __tablename__ = "order_lines"
            id = Column(Integer, primary_key=True)
            order_id = Column(Integer, ForeignKey("orders.id"))
            quantity = Column(Integer)


        class Audit(Base):
            __tablename__ = "audits"
            id = Column(Integer, primary_key=True)
            note = Column(String(200))
    """,
    "shop/schemas.py": """
        from datetime import datetime
        from typing import Annotated, ClassVar, List, Literal, Optional
        from pydantic import BaseModel, Field


        class OrderBase(BaseModel):
            model_config = {}
            kind: ClassVar[str] = "order"
            code: str = Field(max_length=20, description="Code of the order")
            status: Optional[Literal["open", "closed"]] = None


        class OrderIn(OrderBase):
            pass


        class OrderOut(OrderBase):
            id: int
            placed_at: "datetime | None"
            user_name: str
            lines_count: int
            tags: list[str] = []


        class OrderPage(BaseModel):
            items: List[OrderOut]
            total: int
    """,
    "shop/api.py": """
        from fastapi import Depends, FastAPI
        from shop.database import get_db
        from shop.models import Audit, Order, OrderLine, User
        from shop.schemas import OrderIn, OrderOut, OrderPage

        app = FastAPI()


        def _order(db, order_id):
            return load(db, order_id)


        @app.get("/orders", response_model=OrderPage)
        def list_orders(limit: int = 50, db=Depends(get_db)):
            '''The orders of the shop.

            Newest first.
            '''
            orders = db.query(Order).all()
            users = db.query(User).all()
            lines = db.query(OrderLine).all()
            return merge(orders, users, lines)


        @app.post("/orders")
        def create_order(data: OrderIn, db=Depends(get_db)) -> OrderOut:
            order = Order(**data.model_dump())
            db.add(order)
            db.add(Audit(note=data.code))
            return order


        @app.put("/orders/{order_id}", response_model=OrderOut)
        def update_order(order_id: int, data: OrderIn, db=Depends(get_db)):
            order = _order(db, order_id)
            for name, value in data.model_dump().items():
                setattr(order, name, value)
            return order


        @app.delete("/orders/{order_id}")
        def delete_order(order_id: int, db=Depends(get_db)):
            remove(db, _order(db, order_id))
            return {"ok": True}


        @app.get("/stats/{year}")
        def stats(year: int, month: int = 1, db=Depends(get_db)):
            return {"ok": True}
    """,
}


def _scan(root: Path) -> ScanResult:
    for relative, source in FILES.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")
    return Scanner(ScanConfig(load_plugins=False, infer_cooccurrence=False)).scan(root)


def _pairs(columns: tuple[ColumnMapping, ...]) -> set[tuple[str, str]]:
    return {(c.source_column, c.target_column) for c in columns}


def test_the_attributes_of_an_endpoint_are_the_fields_of_its_models(tmp_path: Path) -> None:
    schemas = _scan(tmp_path).graph.schemas
    fields = {f.name: f for f in schemas["endpoint://orders"].fields}
    assert {name: (f.data_type, f.nullable) for name, f in fields.items()} == {
        "code": ("varchar(20)", False), "status": ("string", True), "id": ("integer", False),
        "placed_at": ("timestamp", True), "user_name": ("string", False), "lines_count": ("integer", False),
        "tags": ("array", False),
    }, "inherited fields too; a page of orders is orders; a setting and a class variable are no fields"  # fmt: skip
    assert fields["code"].description == "Code of the order"
    assert "endpoint://stats/{year}" not in schemas, "a mere answer has no attributes"


def test_columns_and_attributes_are_matched_by_what_their_names_say(tmp_path: Path) -> None:
    flows = {(f.scope, f.source.name, f.target.name): _pairs(f.columns) for f in _scan(tmp_path).graph.flows}
    assert flows["list_orders", "orders", "orders"] == {
        ("id", "id"), ("code", "code"), ("status", "status"), ("placed_at", "placed_at"),
    }, "the table the path names"  # fmt: skip
    assert flows["list_orders", "users", "orders"] == {("name", "user_name")}, "an attribute named after its table"
    assert flows["list_orders", "order_lines", "orders"] == {("id", "lines_count")}, "a number of its rows"
    assert flows["create_order", "orders", "orders"] == {("code", "code"), ("status", "status")}
    assert flows["create_order", "orders", "audits"] == set(), "a log keeps its flow, without columns"


def test_a_request_on_one_item_changes_the_table_of_its_resource_where_its_handler_does_not_show_it(
    tmp_path: Path,
) -> None:
    graph = _scan(tmp_path).graph
    (update,) = [f for f in graph.flows if f.scope == "update_order" and f.target.name == "orders"]
    assert (update.detector, _pairs(update.columns)) == ("web.resource", {("code", "code"), ("status", "status")})
    (delete,) = [a for a in graph.accesses if a.attributes.get("statement") == "DELETE"]
    assert (delete.detector, delete.dataset.name, delete.attributes["scope"]) == (
        "web.resource",
        "orders",
        "delete_order",
    )


def test_what_a_route_says_of_itself_is_kept(tmp_path: Path) -> None:
    served = {a.attributes["scope"]: a.attributes for a in _scan(tmp_path).graph.accesses if a.detector == "web.route"}
    assert served["list_orders"]["summary"] == "The orders of the shop."
    assert (served["list_orders"]["parameters"], served["stats"]["parameters"]) == ("limit", "year,month")


def test_the_keys_of_returned_dicts_are_attributes_but_for_acknowledgements() -> None:
    def keys(body: str) -> list[str]:
        (function,) = ast.parse(f"def f():\n    {body}").body
        assert isinstance(function, ast.FunctionDef)
        return [f.name for f in returned_keys(function)]

    assert keys('return {"id": 1, "name": x}') == ["id", "name"]
    assert keys('return [{"id": r.id} for r in rows]') == ["id"]
    assert keys("return jsonify(total=1, rows=rows), 200") == ["total", "rows"]
    assert keys('return {"ok": True, "message": "saved"}') == []
    assert keys("return rows") == []
