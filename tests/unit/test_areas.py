"""The areas of a code base: proposed from what its processes do, corrected by people, followed by every scan."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from lineage_scanner.analysis.communities import communities
from lineage_scanner.areas import AREAS_FILENAME, AreaPlan
from lineage_scanner.cli.app import app
from lineage_scanner.config import ConfigError, ScanConfig
from lineage_scanner.exporters import ExportContext
from lineage_scanner.exporters.areas import Material, divided, folders
from lineage_scanner.exporters.entitix import entitix_document, proposed_areas
from lineage_scanner.pipeline.scanner import Scanner
from tests.entitix_import import import_document

AREAS = ("orders", "staff", "stock", "billing", "fleet")


def _application(root: Path) -> Path:
    """Five resources, each with its models and its routes, and a table everything refers to."""
    (root / "app").mkdir(parents=True)
    (root / "app" / "__init__.py").write_text("", encoding="utf-8")
    header = "from sqlalchemy import Column, ForeignKey, Integer, String\nfrom app.database import Base\n\n"
    tenant = "class Tenant(Base):\n    __tablename__ = 'tenants'\n    id = Column(Integer, primary_key=True)\n"
    (root / "app" / "tenants.py").write_text(header + tenant, encoding="utf-8")
    for area in AREAS:
        models, name = "", area.capitalize()
        for part in ("", "_items", "_notes", "_rules"):
            parent = f"    parent_id = Column(Integer, ForeignKey('{area}.id'))\n" if part else ""
            models += (
                f"class {name}{part.strip('_').capitalize()}(Base):\n    __tablename__ = '{area}{part}'\n"
                f"    id = Column(Integer, primary_key=True)\n    code{part} = Column(String(9))\n{parent}"
                f"    tenant_id = Column(Integer, ForeignKey('tenants.id'))\n\n\n"
            )
        (root / "app" / f"{area}.py").write_text(header + models, encoding="utf-8")
        (root / "app" / f"{area}_api.py").write_text(
            f"from fastapi import FastAPI\nfrom pydantic import BaseModel\nfrom app.{area} import {name}\n\n"
            f"app = FastAPI()\n\n\nclass {name}Out(BaseModel):\n    id: int\n    code: str\n\n\n"
            f"@app.get('/{area}', response_model=list[{name}Out])\ndef list_{area}(db):\n"
            f"    return db.query({name}).all()\n",
            encoding="utf-8",
        )
    return root


def _document(root: Path, plan: AreaPlan | None = None) -> dict[str, list[dict[str, object]]]:
    graph = Scanner(ScanConfig(load_plugins=False)).scan(root).graph
    return entitix_document(graph, ExportContext(project="shop", areas=plan or AreaPlan()))


def test_communities_are_the_dense_parts_of_a_graph() -> None:
    links = {("a", "b"): 3, ("b", "c"): 3, ("a", "c"): 3, ("x", "y"): 3, ("y", "z"): 3, ("x", "z"): 3, ("c", "x"): 1}
    groups = communities([*"zyxcba", "alone"], links)
    assert {n: groups[n] == groups["a"] for n in "abcxyz"} == dict(zip("abcxyz", [True] * 3 + [False] * 3, strict=True))
    assert groups["x"] == groups["y"] == groups["z"] and groups["alone"] == "alone"
    assert communities([*"abcxyz", "alone"], dict(reversed(links.items()))) == groups, "in whatever order it is given"
    assert communities(["a"], {}) == {"a": "a"}


def test_an_application_is_a_data_model_per_area(tmp_path: Path) -> None:
    document = _document(_application(tmp_path / "shop"))
    areas = proposed_areas(document)
    assert set(areas) == {"Orders", "Staff", "Stock", "Billing", "Fleet", "shop"}
    assert areas["Orders"] == ["orders", "orders API", "orders_items", "orders_notes", "orders_rules"]
    assert areas["shop"] == ["tenants"], "a table everything refers to ties nothing together"
    imported = import_document(document)
    assert imported.errors == [] and not imported.skipped and imported.created["projects"] == 6
    models = {p["id"]: p["name"] for p in document["projects"]}
    assert {p["name"]: models[p["project_id"]] for p in document["processes"]}["View orders · shop"] == "Orders"
    assert {p["system_id"] for p in document["projects"]} == {1}


def test_a_scan_of_a_few_entities_is_one_data_model(tmp_path: Path) -> None:
    (tmp_path / "load.sql").write_text("insert into mart.b select x from raw.a;\n", encoding="utf-8")
    document = _document(tmp_path)
    assert [p["name"] for p in document["projects"]] == ["shop"]
    assert {tuple(e["project_ids"]) for e in document["entities"]} == {(1,)}  # type: ignore[arg-type]


def test_an_entity_is_shown_in_the_areas_that_use_it_and_a_process_is_where_its_api_is() -> None:
    material = Material(["a", "a API", "b", "c"], titles={"Manage a": "A", "Load": "Load"}, apis={"Manage a": "a API"})
    material.uses.update({("Manage a", "a"): 1, ("Manage a", "a API"): 1, ("Manage a", "b"): 9, ("Load", "b"): 2})
    areas = divided(material, "shop", AreaPlan({"First": ("a", "a API"), "Second": ("b",)}))
    assert areas.processes == {"Manage a": "First", "Load": "Second"}
    assert (areas.shown_in("b"), areas.shown_in("a")) == (["Second", "First"], ["First"])
    assert areas.entities["c"] == "shop", "linked to nothing"


def test_an_api_is_where_its_tables_are_even_when_those_hold_together_without_it() -> None:
    tables = {f"{area}{part}": f"app/{area}.py" for area in ("orders", "staff") for part in ("", "_items", "_notes")}
    apis = {"View orders": "orders API", "View staff": "staff API"}
    material = Material([*tables, *apis.values()], modules=tables, apis=apis, titles={p: p[5:].title() for p in apis})
    for process, api in apis.items():
        material.uses.update({(process, api): 2, (process, api.removesuffix(" API")): 2})
        material.changes.add((process, api))
    material.references.update((t, t.partition("_")[0]) for t in tables if "_" in t)
    areas = divided(material, "shop", AreaPlan({"Crew": ("staff",)}))
    assert areas.entities["orders API"] == areas.entities["orders_notes"] == "Orders"
    assert areas.entities["staff API"] == areas.processes["View staff"] == "Crew"


def test_folders_say_what_files_are_about_but_not_those_of_layers_and_migrations() -> None:
    assert list(folders("src/shop/orders/models/row.py")) == ["shop", "orders"]
    assert list(folders("shop/orders/migrations/tenant/0007_tax.py")) == ["shop", "orders"]
    assert list(folders("warehouse/models/staging/gtfs_rt/stg_trips.sql")) == ["gtfs_rt"]
    assert list(folders(".github/workflows/ci.yml")) == list(folders("sql/ddl/tables.sql")) == []


def _filler(*areas: str) -> dict[str, str]:
    """Tables of other areas, so that there is something to divide: by folder."""
    return {f"{area}_{n}": area for area in areas for n in "abcdefgh"}


def test_entities_no_process_links_are_divided_by_their_folder_and_name() -> None:
    located = {**_filler("rides", "fares"), "cases API": "case", "case_costs API": "case", "evidence": "case"}
    material = Material([*located, "stg_fares", "sales.case", "alone"])
    material.folders.update(dict.fromkeys(located.items(), 3))
    material.folders.update(dict.fromkeys(((entity, "shop") for entity in material.entities), 9))
    areas = divided(material, "shop", AreaPlan()).entities
    assert {areas[e] for e in ("cases API", "case_costs API", "evidence", "sales.case")} == {"Case"}
    assert areas["rides_a"] == "Rides" and areas["stg_fares"] == areas["fares_a"] == "Fares"
    assert areas["alone"] == "shop", "a folder of everything says nothing"


def test_areas_are_named_as_the_code_base_writes_them_and_never_alike() -> None:
    located = {**_filler("gtfs_rt_v2", "ridesDaily", "fares"), "x": "Shop", "y": "Shop", "z": "Shop"}
    material = Material([*located, "lone"], modules=dict.fromkeys("xyz", "app/returns.py"))
    material.folders.update(dict.fromkeys(located.items(), 1))
    names = set(divided(material, "shop", AreaPlan()).entities.values())
    assert names == {"GTFS RT v2", "Rides daily", "Fares", "Returns", "shop"}, (
        "Shop would be the data model of the rest"
    )


def test_a_large_code_base_has_as_many_areas_as_people_find_their_way_in() -> None:
    located = {f"{n}{part}": f"area{n}x" for n in range(60) for part in "abcdefgh"}
    material = Material(list(located))
    material.folders.update(dict.fromkeys(located.items(), 3))
    areas = divided(material, "shop", AreaPlan()).entities
    assert len(set(areas.values()) - {"shop"}) == 40 and "shop" in areas.values(), "those linked with none fall apart"
    material.flows.update((f"{n}a", f"{(n + 1) % 60}a") for n in range(60))
    areas = divided(material, "shop", AreaPlan()).entities
    assert len(set(areas.values())) == 40 and "shop" not in areas.values(), "others join those they are linked with"
    assert all(areas[f"{n}a"] == areas[f"{n}h"] for n in range(60))


def test_migrations_are_no_process_and_no_area(tmp_path: Path) -> None:
    root = tmp_path / "shop"
    (root / "db" / "migration").mkdir(parents=True)
    (root / "db" / "migration" / "V2__fill.sql").write_text(
        "create table totals (id int);\ninsert into totals select id from orders;\n", encoding="utf-8"
    )
    (root / "load.sql").write_text("insert into mart.daily select id from orders;\n", encoding="utf-8")
    document = _document(root)
    assert [p["name"] for p in document["processes"]] == ["Load · shop"]
    assert "totals" in {e["name"] for e in document["entities"]}, "what a migration creates is a table"


def test_people_decide_and_new_entities_join_their_neighbours(tmp_path: Path) -> None:
    root = _application(tmp_path / "shop")
    plan = AreaPlan({"Sales": ("orders", "billing*"), "People": ("staff", "staff API")}, {"CRM": ("Sales",)})
    document = _document(root, plan)
    areas = proposed_areas(document)
    assert {"orders", "orders API", "orders_items", "billing", "billing API"} <= set(areas["Sales"])
    assert {"staff", "staff API", "staff_notes"} <= set(areas["People"])
    assert {"Stock", "Fleet"} <= set(areas), "what the plan does not know is proposed"
    systems = {s["id"]: s["name"] for s in document["systems"]}
    assert {p["name"]: systems[p["system_id"]] for p in document["projects"]}["Sales"] == "CRM"
    assert systems[1] == "shop" and import_document(document).errors == []


def test_the_command_writes_a_plan_and_keeps_what_people_changed(tmp_path: Path) -> None:
    root, runner = _application(tmp_path / "shop"), CliRunner()
    assert runner.invoke(app, ["areas", str(root), "--dry-run"]).exit_code == 0
    path = root / AREAS_FILENAME
    assert not path.exists()
    assert runner.invoke(app, ["areas", str(root)]).exit_code == 0
    written = AreaPlan.read(path)
    assert "orders_items" in written.areas["Orders"]
    path.write_text("areas:\n  Sales: [orders, orders API]\n  Yard: ['fleet*']\n", encoding="utf-8")
    assert runner.invoke(app, ["areas", str(root)]).exit_code == 0
    plan = AreaPlan.read(path)
    assert plan.areas["Sales"][:2] == ("orders", "orders API") and "orders_items" in plan.areas["Sales"]
    assert plan.areas["Yard"] == ("fleet*",), "a pattern stands for its entities"
    again = path.read_text(encoding="utf-8")
    assert runner.invoke(app, ["areas", str(root)]).exit_code == 0 and path.read_text(encoding="utf-8") == again
    out = tmp_path / "out"
    assert runner.invoke(app, ["scan", str(root), "-f", "entitix", "-o", str(out), "-q"]).exit_code == 0
    document = json.loads((out / "lineage.entitix.json").read_text(encoding="utf-8"))
    assert {"Sales", "Yard"} <= {p["name"] for p in document["projects"]}
    assert not [e for e in document["entities"] if AREAS_FILENAME in e["description"]], "the plan is no source"


def test_the_command_creates_the_configured_file(tmp_path: Path) -> None:
    root, runner = _application(tmp_path / "shop"), CliRunner()
    (root / ".lineage-scanner.yml").write_text("areas_file: areas.yml\n", encoding="utf-8")
    assert runner.invoke(app, ["scan", str(root), "-o", str(tmp_path / "out")]).exit_code == 2, "a scan needs it"
    assert runner.invoke(app, ["areas", str(root)]).exit_code == 0
    assert "Orders" in AreaPlan.read(root / "areas.yml").areas and not (root / AREAS_FILENAME).exists()


def test_a_plan_is_read_strictly(tmp_path: Path) -> None:
    path = tmp_path / "areas.yml"
    for text in ("areas: [a]", "areas: {A: b}", "area: {}", "- a", "areas: {", "areas: {A: [x]}\nsystems: {S: [B]}"):
        path.write_text(text, encoding="utf-8")
        with pytest.raises(ConfigError):
            AreaPlan.read(path)
    path.write_text("", encoding="utf-8")
    assert not AreaPlan.read(path)
    plan = AreaPlan({"Dane osobowe": ("użytkownicy", "x*")}, {"CRM": ("Dane osobowe",)})
    path.write_text(plan.render(), encoding="utf-8")
    assert AreaPlan.read(path) == plan
    assert (plan.area_of("x1"), plan.area_of("y"), plan.system_of("Dane osobowe")) == ("Dane osobowe", "", "CRM")
    (tmp_path / ".lineage-scanner.yml").write_text("areas_file: missing.yml\n", encoding="utf-8")
    assert CliRunner().invoke(app, ["scan", str(tmp_path), "-o", str(tmp_path / "out")]).exit_code == 2
