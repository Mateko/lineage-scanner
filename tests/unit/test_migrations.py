"""Alembic migrations as the steps of one workflow."""

from __future__ import annotations

import ast
from pathlib import Path
from textwrap import dedent

from lineage_scanner.analysis.code.alembic import parse_migrations
from lineage_scanner.config import ScanConfig
from lineage_scanner.exporters import ExportContext
from lineage_scanner.exporters.entitix import entitix_document
from lineage_scanner.pipeline.scanner import Scanner


def _revision(revision: str, down: str, message: str, body: str) -> str:
    return dedent(f'''
        """{message}

        Revision ID: {revision}
        """
        from alembic import op

        revision = "{revision}"
        down_revision = {down}


        def upgrade() -> None:
            op.execute("{body}")
    ''').lstrip()


def test_a_revision_is_a_task_after_those_it_revises() -> None:
    (dag,) = parse_migrations(
        ast.parse(_revision("003", '("001", "002")', "Merge heads", "select 1")), "db/versions/003.py"
    )
    (task,) = dag.tasks
    assert (dag.dag_id, dag.framework, dag.title) == ("db", "alembic", "Database migrations")
    assert (task.task_id, task.upstream, task.title) == ("003", ("001", "002"), "Merge heads")
    untitled = ast.parse('"""Revision ID: 9"""\nimport alembic\nrevision: str = "9"\ndown_revision = None\n')
    (dag,) = parse_migrations(untitled, "db/9.py")
    assert (dag.tasks[0].upstream, dag.tasks[0].title) == ((), "")
    assert parse_migrations(ast.parse('revision = "1"'), "x.py") == (), "any module may have a revision"
    assert parse_migrations(ast.parse("from alembic import op\nrevision = make()"), "x.py") == ()


def test_migrations_are_one_workflow_in_revision_order_and_no_process_of_entitix(tmp_path: Path) -> None:
    versions = tmp_path / "backend" / "alembic" / "versions"
    versions.mkdir(parents=True)
    for name, source in {
        "b.py": _revision("b1", '"a1"', "Backfill the desks", "insert into desks (name) select desk from trades"),
        "a.py": _revision("a1", "None", "Drop test trades", "delete from trades where status = 'test'"),
    }.items():
        (versions / name).write_text(source, encoding="utf-8")
    graph = Scanner(ScanConfig(load_plugins=False, project="shop")).scan(tmp_path).graph
    titles = {j.name: (j.title, j.parent, j.upstream) for j in graph.jobs.values()}
    assert titles["backend/alembic.b1"] == ("Backfill the desks", "backend/alembic", ("backend/alembic.a1",))
    assert titles["backend/alembic.a1"] == ("Drop test trades", "backend/alembic", ())
    assert entitix_document(graph, ExportContext(project="shop"))["processes"] == [], "they change the schema, once"
    assert {(f.source.name, f.target.name, f.job.name) for f in graph.flows} == {
        ("trades", "desks", "backend/alembic.b1")
    }
