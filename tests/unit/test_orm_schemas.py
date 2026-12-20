"""Table schemas from SQLAlchemy models and ``Table`` objects."""

from __future__ import annotations

from pathlib import Path

from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.files import DiscoveryOptions, FileDiscovery
from lineage_scanner.domain.models import SchemaField
from lineage_scanner.pipeline.scanner import Scanner
from lineage_scanner.schemas import SchemaCollector
from lineage_scanner.schemas.orm import orm_relations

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
    return {r.name: list(r.fields) for r in orm_relations([("app/models.py", source)]).get("app/models.py", [])}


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


SQLMODEL_BASE = """
from datetime import datetime
from sqlalchemy import DateTime
from sqlmodel import Field, SQLModel


class Stamped(SQLModel):
    created_at: datetime = Field(default_factory=datetime.now, sa_type=DateTime(timezone=True))
"""
SQLMODEL = """
import enum
import uuid
from decimal import Decimal
from typing import Annotated, ClassVar, Optional

from pydantic import EmailStr
from sqlalchemy import JSON, Column, Text
from sqlmodel import Field, Relationship, SQLModel

from app.base import Stamped


class Color(str, enum.Enum):
    RED = "red"


class HeroBase(Stamped):
    name: str = Field(index=True)
    secret: Optional[str] = None
    nick: str | None = Field(default=None, max_length=32, description="Short name")


class HeroPublic(HeroBase):
    id: int


class TeamMember(HeroBase, table=True):
    kind: ClassVar[str] = "member"
    id: int | None = Field(default=None, primary_key=True)
    code: uuid.UUID
    mail: EmailStr = Field(unique=True, max_length=255)
    color: Color = Color.RED
    paid: Decimal = Field(max_digits=10, decimal_places=2)
    active: bool = True
    tags: list[str] = Field(default=[], sa_column=Column(JSON, nullable=False))
    note: str = Field(sa_column=Column("remark", Text))
    forced: str | None = Field(default=None, nullable=False, sa_column_kwargs={"name": "forced_x", "comment": "Why"})
    team_id: int | None = Field(default=None, foreign_key="team.id")
    label: Annotated[str, Field(max_length=9)]
    team: Optional["Team"] = Relationship(back_populates="members")


class Team(SQLModel, table=True):
    __tablename__ = "teams"
    __table_args__ = {"schema": "ref"}
    id: int = Field(primary_key=True)
    members: list[TeamMember] = Relationship(back_populates="team")
"""


def test_sqlmodel_classes_with_a_table_declare_its_columns_as_sqlmodel_creates_them() -> None:
    relations = orm_relations([("app/base.py", SQLMODEL_BASE), ("app/models.py", SQLMODEL)])
    assert {r.name for found in relations.values() for r in found} == {"teammember", "ref.teams"}, (
        "a class without table=True is a model of data, not of a table; the name is the class's, lower-cased"
    )
    (member,) = (r for r in relations["app/models.py"] if r.name == "teammember")
    assert list(member.fields) == [
        SchemaField("id", "INTEGER", False, True),
        SchemaField("code", "UUID", False),
        SchemaField("mail", "VARCHAR(255)", False),
        SchemaField("color", "ENUM(Color)", False),
        SchemaField("paid", "NUMERIC(10, 2)", False),
        SchemaField("active", "BOOLEAN", False),
        SchemaField("tags", "JSON", False),
        SchemaField("remark", "TEXT", True),
        SchemaField("forced_x", "VARCHAR", False, description="Why"),
        SchemaField("team_id", "INTEGER", True, description="References team.id.", references="team.id"),
        SchemaField("label", "VARCHAR(9)", False),
        SchemaField("name", "VARCHAR", False),
        SchemaField("secret", "VARCHAR", True),
        SchemaField("nick", "VARCHAR(32)", True, description="Short name"),
        SchemaField("created_at", "TIMESTAMP WITH TIME ZONE", False),
    ], "as in CREATE TABLE of SQLModel 0.0.51, without relationships and class variables, bases of other modules too"


def test_mixins_of_other_modules_give_their_columns_to_sqlalchemy_models() -> None:
    kit = "from sqlalchemy import Column, Integer\n\n\nclass RecordModel:\n    id = Column(Integer, primary_key=True)\n"
    models = (
        "from sqlalchemy import Column, String\nfrom shop.kit import RecordModel\n\n\n"
        "class Coupon(RecordModel):\n    __tablename__ = 'coupons'\n    code = Column(String(20))\n"
    )
    relations = orm_relations(
        [("shop/kit.py", kit), ("shop/models/__init__.py", ""), ("shop/models/coupon.py", models)]
    )
    (coupons,) = relations["shop/models/coupon.py"]
    assert [f.name for f in coupons.fields] == ["code", "id"]
