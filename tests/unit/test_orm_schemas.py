"""Table schemas from SQLAlchemy models and ``Table`` objects."""

from __future__ import annotations

import ast
from pathlib import Path

from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import DiscoveryOptions, FileDiscovery
from lineage_scanner.domain.models import SchemaField
from lineage_scanner.pipeline.scanner import Scanner
from lineage_scanner.schemas import SchemaCollector
from lineage_scanner.schemas.orm import sqlalchemy_relations

DECLARATIVE = """
import enum
from decimal import Decimal
from typing import Optional

import sqlalchemy as sa
from sqlalchemy import Column as SAColumn, DateTime, Enum, ForeignKey, Integer, Numeric, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Status(str, enum.Enum):
    OPEN = "open"


class Base(DeclarativeBase):
    pass


class Audited:
    created_at = SAColumn(DateTime(timezone=True), comment="When the row was written")


class Column(Base):  # a model named like SQLAlchemy's Column, which the module imports as SAColumn
    __tablename__ = "columns"
    id = SAColumn(Integer, primary_key=True)


class Order(Audited, Base):
    __tablename__ = "orders"
    __table_args__ = (sa.UniqueConstraint("ref"), {"schema": "oms"})

    id: Mapped[int] = mapped_column(primary_key=True)
    ref: Mapped[str] = mapped_column(String(32), doc="Client reference")
    note: Mapped[str | None]
    price: Mapped[Optional[Decimal]] = mapped_column(Numeric(18, 4))
    status = SAColumn("state", Enum(Status), nullable=False)
    desk_id = SAColumn(Integer, ForeignKey("ref.desks.id"))
    fills: Mapped[list["Fill"]] = relationship(back_populates="order")

    @property
    def label(self) -> str:
        return self.ref
"""


def _relations(source: str) -> dict[str, list[SchemaField]]:
    return {r.name: list(r.fields) for r in sqlalchemy_relations(ast.parse(source), "app/models.py")}


def test_a_model_declares_the_columns_of_its_table_with_their_types() -> None:
    relations = _relations(DECLARATIVE)
    assert set(relations) == {"columns", "oms.orders"}
    assert relations["oms.orders"] == [
        SchemaField("id", "INTEGER", False, True),
        SchemaField("ref", "VARCHAR(32)", False, description="Client reference"),
        SchemaField("note", "VARCHAR", True),
        SchemaField("price", "NUMERIC(18, 4)", True),
        SchemaField("state", "ENUM(Status)", False),
        SchemaField("desk_id", "INTEGER", True, description="References ref.desks.id.", references="ref.desks.id"),
        SchemaField("created_at", "TIMESTAMP WITH TIME ZONE", True, description="When the row was written"),
    ], "its own columns, then those of its mixin; a relationship is no column"
    assert relations["columns"] == [SchemaField("id", "INTEGER", False, True)]


def test_core_tables_and_flask_models() -> None:
    core = _relations(
        "from sqlalchemy import Column, Integer, MetaData, String, Table\n"
        "fills = Table('fills', MetaData(), Column('id', Integer, primary_key=True),\n"
        "              Column('venue', String(length=8), nullable=False, comment='MIC'), schema='oms')\n"
    )
    assert core == {
        "oms.fills": [
            SchemaField("id", "INTEGER", False, True),
            SchemaField("venue", "VARCHAR(8)", False, False, "MIC"),
        ]
    }
    flask = _relations(
        "from app.extensions import db\n"
        "class User(db.Model):\n    __tablename__ = 'users'\n"
        "    id = db.Column(db.Integer, primary_key=True)\n"
        "    email = db.Column(db.String(120), unique=True, nullable=False)\n"
    )
    assert flask == {"users": [SchemaField("id", "INTEGER", False, True), SchemaField("email", "VARCHAR(120)", False)]}


def test_tables_of_other_libraries_are_no_models() -> None:
    assert _relations("import boto3\nusers = boto3.resource('dynamodb').Table('users')\n") == {}
    assert _relations("import pandera as pa\nschema = pa.DataFrameSchema({'a': pa.Column(int)})\n") == {}


def test_a_scan_types_the_tables_of_its_models(tmp_path: Path) -> None:
    (tmp_path / "app").mkdir()
    (tmp_path / "app" / "models.py").write_text(DECLARATIVE)
    (tmp_path / "app" / "helpers.py").write_text("def total(rows):\n    return sum(rows)\n")
    (tmp_path / "app" / "report.py").write_text(
        "import pandas as pd\n\ndef load(con):\n    return pd.read_sql('SELECT ref, price FROM oms.orders', con)\n"
    )
    config = ScanConfig()
    result = Scanner(config).scan(tmp_path)
    fields = result.graph.schemas["warehouse://oms.orders"].fields
    assert [(f.name, f.data_type) for f in fields][:2] == [("id", "INTEGER"), ("ref", "VARCHAR(32)")]
    files = FileDiscovery(DiscoveryOptions()).discover(tmp_path)
    relevant, _ = SchemaCollector.create().inputs(files)
    assert [f.relative_path for f in relevant] == ["app/models.py"], "a module without models is no schema input"


def test_a_scan_reads_models_written_only_in_the_style_of_sqlalchemy_2(tmp_path: Path) -> None:
    (tmp_path / "coupon.py").write_text(
        "from sqlalchemy import ForeignKey, String\nfrom sqlalchemy.orm import Mapped, mapped_column\n"
        "from shop.kit import RecordModel\n\n\nclass Coupon(RecordModel):\n    __tablename__ = 'coupons'\n"
        "    code: Mapped[str] = mapped_column(String(20))\n"
        "    order_id: Mapped[int] = mapped_column(ForeignKey('orders.id'))\n",
        encoding="utf-8",
    )
    (tmp_path / "gift.py").write_text(
        "from sqlalchemy.orm import Mapped\nfrom shop.kit import RecordModel\n\n\n"
        "class Gift(RecordModel):\n    __tablename__ = 'gifts'\n    amount: Mapped[int]\n",
        encoding="utf-8",
    )
    scanner = Scanner(ScanConfig(load_plugins=False))
    catalog = scanner.collect_schemas(scanner.discover(tmp_path)).catalog
    coupons, gifts = catalog.lookup("coupons"), catalog.lookup("gifts")
    assert coupons is not None and gifts is not None and gifts.columns == ("amount",)
    assert {f.name: f.references for f in coupons.fields} == {"code": "", "order_id": "orders.id"}
