"""Cross-module Python data-flow: module index, symbolic summaries and the linker, through the real pipeline."""

from __future__ import annotations

import pickle
from pathlib import Path
from textwrap import dedent

import pytest

from lineage_scanner.analysis.code.frontends.python_ast import PythonFrontend
from lineage_scanner.analysis.code.linking import LINKER_DETECTOR
from lineage_scanner.analysis.code.modules import ModuleIndex, import_aliases, module_name, resolve_relative, statements
from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.linkage import AccessRef, CallRef, ParamRef, placeholders, substitute
from lineage_scanner.pipeline.scanner import Scanner, ScanResult

LAKE = """
    import pandas as pd
    from sqlalchemy import create_engine

    ENGINE = create_engine("postgresql://db/market")


    def save(df, path):
        df.to_parquet(path)


    def save_table(df, table):
        df.to_parquet(f"s3://lake/{table}.parquet")


    def load_prices():
        return pd.read_csv("data/prices.csv")


    def load(table):
        return pd.read_sql(f"select * from {table}", ENGINE)


    class Lake:
        def write(self, df, name):
            df.to_parquet(name)
"""


def _scan(root: Path, files: dict[str, str], **config: object) -> ScanResult:
    for relative, source in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source).lstrip(), encoding="utf-8")
    settings = ScanConfig(load_plugins=False, infer_cooccurrence=False, **config)  # type: ignore[arg-type]
    return Scanner(settings).scan(root)


def _linked(result: ScanResult) -> set[tuple[str, str]]:
    """Flows only the linker found (data-flow across modules, or statements materialised at a call site)."""
    graph = {f.key for f in result.graph.flows}
    assert all(f.key in graph for f in result.linked.flows)
    return {(f.source.id, f.target.id) for f in result.linked.flows}


# ------------------------------------------------------------------ module index
@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("pkg/sub/mod.py", "pkg.sub.mod"),
        ("pkg/__init__.py", "pkg"),
        ("src\\pkg\\io.py", "src.pkg.io"),
        ("stubs/api.pyi", "stubs.api"),
        ("script.py", "script"),
    ],
)
def test_module_name(path: str, expected: str) -> None:
    assert module_name(path) == expected


def test_relative_import_resolution() -> None:
    assert resolve_relative("pkg.sub.mod", 1, "io") == "pkg.sub.io"
    assert resolve_relative("pkg.sub.mod", 2, None) == "pkg"
    assert resolve_relative("pkg.sub", 1, "mod", is_package=True) == "pkg.sub.mod"
    assert resolve_relative("mod", 3, "x") is None


def test_module_index_resolves_suffixes_and_breaks_ties_by_proximity() -> None:
    index = ModuleIndex(["src.quant.lake", "a.utils", "b.utils", "a.job", "c.utils"])
    assert index.resolve_module("quant.lake") == "src.quant.lake"
    assert index.resolve_module("utils", importer="a.job") == "a.utils"
    assert index.resolve_module("utils") is None  # ambiguous without an importer
    assert index.resolve_module("utils", importer="x.job") is None  # equally distant
    assert index.resolve_callee("quant.lake.Lake.write") == "src.quant.lake.Lake.write"
    assert index.resolve_callee("pandas.read_csv") is None
    assert index.resolve_callee("src.quant.lake") is None  # nothing left after the module
    restored = pickle.loads(pickle.dumps(index))
    assert restored.resolve_module("quant.lake") == "src.quant.lake"
    assert restored.fingerprint == index.fingerprint
    assert len(restored) == len(index) == 5


def test_statements_find_the_imports_a_walk_of_the_whole_tree_finds() -> None:
    import ast

    tree = ast.parse(
        dedent("""
        import os
        try:
            import ujson as json
        except ImportError:
            import json
        class Loader:
            def load(self):
                from pkg.io import read
                match os.name:
                    case "nt":
                        from pkg.win import path
        if True:
            with open("x") as f:
                for _ in f:
                    from .sibling import helper
    """)
    )
    walked = import_aliases(ast.walk(tree), "pkg.mod")
    assert import_aliases(statements(tree.body), "pkg.mod") == walked
    assert set(walked) == {"os", "json", "read", "path", "helper"}


def test_placeholders_skip_environment_references() -> None:
    assert placeholders("s3://{bucket}/${ENV}/{table}.parquet") == ("bucket", "table")
    assert substitute("{a}/{b}", {"a": "x"}) == "x/{b}"


def test_frontend_resolves_relative_imports() -> None:
    source = "from .lake import load\nfrom .. import config\nimport pandas as pd\nload(1)\nconfig.get()\npd.read_csv(2)"
    model = PythonFrontend().parse(source, "pkg/sub/features.py")
    callees = {call.callee: call.qualified for call in model.calls}
    assert callees == {"pkg.sub.lake.load": True, "pkg.config.get": True, "pandas.read_csv": True}
    assert model.imports["load"] == "pkg.sub.lake.load"
    package = PythonFrontend().parse("from .io import save\nsave(1)", "pkg/__init__.py")
    assert package.calls[0].callee == "pkg.io.save"


# -------------------------------------------------------------- module summaries
def test_modules_export_symbolic_summaries(tmp_path: Path) -> None:
    result = _scan(
        tmp_path,
        {
            "quant/lake.py": LAKE,
            "jobs/daily.py": "from quant.lake import load, save\npx = load('eod')\nsave(px, 'out/px.parquet')\n",
        },
    )
    linkages = {r.linkage.module: r.linkage for r in result.results if r.linkage is not None}
    lake = {f.name: f for f in linkages["quant.lake"].functions}
    save, load = lake["quant.lake.save"], lake["quant.lake.load"]
    assert [(t.text, t.writes) for t in save.templates] == [("{path}", True)]
    assert save.writes[0].template == save.templates[0].id
    assert ParamRef("quant.lake.save", "df") in save.writes[0].dependencies
    (template,) = load.templates
    assert (template.text, template.sql, template.reads) == ("select * from {table}", True, True)
    assert AccessRef(template.id) in load.returns
    assert not any(getattr(item, "id", "").startswith("warehouse://{") for item in load.returns)  # placeholder
    calls = {c.target: c for c in linkages["jobs.daily"].calls}
    assert calls["quant.lake.load"].arguments[0].value == "eod"
    assert CallRef(calls["quant.lake.load"].key) in calls["quant.lake.save"].arguments[0].taint


# ------------------------------------------------------------------------ linker
def test_returns_and_parameterised_accesses_resolve_across_modules(tmp_path: Path) -> None:
    result = _scan(
        tmp_path,
        {
            "src/quant/__init__.py": "from .lake import load_prices, save\n",
            "src/quant/lake.py": LAKE,
            "src/quant/features.py": """
                from .lake import load


                def momentum(table):
                    px = load(table)
                    return px.pct_change()
            """,
            "jobs/daily.py": """
                import quant.lake as lk
                from quant import load_prices, save
                from quant.features import momentum
                from quant.lake import Lake, save_table

                px = load_prices()
                save(px, "out/prices.parquet")
                mom = momentum("prices_eod")
                save_table(mom, "momentum")
                Lake().write(mom, "out/mom.parquet")
                lk.save(mom.join(px), "out/joined.parquet")


                def refresh(name):
                    momentum(name).to_csv("out/" + name + ".csv")


                refresh("prices_intraday")
            """,
        },
    )
    assert _linked(result) == {
        ("file://data/prices.csv", "file://out/prices.parquet"),  # re-exported from quant/__init__.py
        ("warehouse://prices_eod", "s3://lake/momentum.parquet"),  # templated SQL read + f-string write
        ("warehouse://prices_eod", "file://out/mom.parquet"),  # method on an instance (self is skipped)
        ("warehouse://prices_eod", "file://out/joined.parquet"),  # module alias
        ("file://data/prices.csv", "file://out/joined.parquet"),
        ("warehouse://prices_intraday", "file://out/prices_intraday.csv"),  # bound through a caller parameter
    }
    linked = {(a.dataset.id, a.mode.value, a.location.path) for a in result.linked.accesses}
    assert ("warehouse://prices_eod", "read", "jobs/daily.py") in linked
    assert ("s3://lake/momentum.parquet", "write", "jobs/daily.py") in linked
    access = next(a for a in result.linked.accesses if a.dataset.id == "warehouse://prices_intraday")
    assert dict(access.attributes)["via"] == "src.quant.lake.load"
    assert {f.detector for f in result.linked.flows} == {LINKER_DETECTOR}
    assert result.graph.stats().files == 4  # linked findings are not a file


def test_unknown_arguments_fall_back_to_the_templated_dataset(tmp_path: Path) -> None:
    result = _scan(
        tmp_path,
        {
            "quant/lake.py": LAKE,
            "jobs/run.py": "import sys\nfrom quant.lake import load, save\nsave(load(sys.argv[1]), 'out/x.parquet')\n",
        },
    )
    assert _linked(result) == {("warehouse://{table}", "file://out/x.parquet")}


def test_writes_inside_helpers_get_their_callers_inputs(tmp_path: Path) -> None:
    result = _scan(
        tmp_path,
        {
            "etl/sinks.py": """
                def publish(df):
                    df.to_parquet("s3://lake/published.parquet")


                def forward(df):
                    publish(df.dropna())
            """,
            "etl/job.py": """
                import pandas as pd
                from etl.sinks import forward

                forward(pd.read_csv("raw/fills.csv"))
            """,
        },
    )
    assert _linked(result) == {("file://raw/fills.csv", "s3://lake/published.parquet")}


def test_recursion_across_modules_terminates(tmp_path: Path) -> None:
    result = _scan(
        tmp_path,
        {
            "rec/a.py": """
                import pandas as pd
                from rec.b import pong


                def ping(n):
                    if n:
                        return pong(n - 1)
                    return pd.read_csv("seed.csv")
            """,
            "rec/b.py": """
                from rec.a import ping


                def pong(n):
                    return ping(n)
            """,
            "rec/job.py": "from rec.b import pong\npong(3).to_csv('out.csv')\n",
        },
    )
    assert ("file://seed.csv", "file://out.csv") in _linked(result)


def test_a_call_given_its_own_result_terminates(tmp_path: Path) -> None:
    result = _scan(
        tmp_path,
        {
            "feed.py": """
                import pandas as pd

                def advance(seen):
                    return pd.concat([seen, pd.read_csv("ticks.csv")])

                def trim(seen):
                    return pd.concat([seen, pd.read_csv("calendar.csv")])
            """,
            "poller.py": """
                from feed import advance, trim

                class Poller:
                    def step(self):
                        self.seen = advance(self.kept)
                        self.kept = trim(self.seen)

                    def save(self):
                        self.kept.to_parquet("seen.parquet")
            """,
        },
    )
    assert _linked(result) == {
        ("file://ticks.csv", "file://seen.parquet"),
        ("file://calendar.csv", "file://seen.parquet"),
    }


def test_ambiguous_imports_resolve_to_nothing(tmp_path: Path) -> None:
    helper = "import pandas as pd\n\ndef load():\n    return pd.read_csv('{}.csv')\n"
    result = _scan(
        tmp_path,
        {
            "a/utils.py": helper.format("a"),
            "b/utils.py": helper.format("b"),
            "a/job.py": "from utils import load\nload().to_csv('out_a.csv')\n",
            "c/job.py": "from utils import load\nload().to_csv('out_c.csv')\n",
        },
    )
    assert _linked(result) == {("file://a.csv", "file://out_a.csv")}  # sibling module wins; c/ is ambiguous


def test_cross_module_can_be_disabled(tmp_path: Path) -> None:
    files = {"quant/lake.py": LAKE, "job.py": "from quant.lake import load_prices\nload_prices().to_csv('o.csv')\n"}
    assert _linked(_scan(tmp_path, files)) == {("file://data/prices.csv", "file://o.csv")}
    disabled = _scan(tmp_path, files, cross_module=False)
    assert not _linked(disabled)
    assert all(r.linkage is None for r in disabled.results)


def test_linkage_survives_worker_processes(tmp_path: Path) -> None:
    files = {f"pkg/noise_{i}.py": f"X = {i}\n" for i in range(30)}
    files |= {"quant/lake.py": LAKE, "job.py": "from quant.lake import load_prices\nload_prices().to_csv('o.csv')\n"}
    result = _scan(tmp_path, files, workers=2)
    assert _linked(result) == {("file://data/prices.csv", "file://o.csv")}


def test_keywords_sql_statements_and_unknown_write_targets(tmp_path: Path) -> None:
    result = _scan(
        tmp_path,
        {
            "quant/lake.py": LAKE,
            "quant/sql.py": """
                import sqlite3

                con = sqlite3.connect("warehouse.db")


                def copy(src, dst):
                    con.execute(f"INSERT INTO {dst} SELECT * FROM {src}")
            """,
            "jobs/nightly.py": """
                import sys
                from quant.lake import load_prices, save_table
                from quant.sql import copy

                copy(dst="mart.prices", src="staging.prices")
                save_table(table=sys.argv[1], df=load_prices())
            """,
        },
    )
    assert _linked(result) == {
        ("warehouse://staging.prices", "warehouse://mart.prices"),  # flow of the materialised statement
        ("file://data/prices.csv", "s3://lake/{table}.parquet"),  # unknown table: the templated dataset
    }


def test_long_chains_and_large_recursive_rings(tmp_path: Path) -> None:
    files = {
        "chain/m0.py": """
            import pandas as pd
            from sqlalchemy import create_engine

            E = create_engine("postgresql://h/db")


            def f0(table):
                return pd.read_sql(f"select * from {table}", E)
        """,
    }
    for i in range(1, 60):
        files[f"chain/m{i}.py"] = (
            f"from chain.m{i - 1} import f{i - 1}\n\ndef f{i}(t):\n    return f{i - 1}(t).dropna()\n"
        )
    size = 40
    for i in range(size):
        seed = "    return pd.read_csv('ring_seed.csv')\n" if i == size // 2 else ""
        files[f"ring/r{i}.py"] = (
            f"import pandas as pd\nfrom ring.r{(i + 1) % size} import g{(i + 1) % size}\n\n"
            f"def g{i}(k):\n    if k:\n        return g{(i + 1) % size}(k - 1)\n{seed}"
        )
    files["job.py"] = (
        "from chain.m59 import f59\nfrom ring.r0 import g0\n"
        "f59('deep').to_parquet('out/deep.parquet')\ng0(3).to_csv('out/ring.csv')\n"
    )
    assert _linked(_scan(tmp_path, files)) == {
        ("warehouse://deep", "file://out/deep.parquet"),
        ("file://ring_seed.csv", "file://out/ring.csv"),
    }


def test_the_graph_knows_what_a_module_calls_of_others(tmp_path: Path) -> None:
    files = {
        "etl/lake.py": LAKE,
        "etl/__init__.py": "from etl.lake import load_prices",
        "etl/schema.py": """
            class Mutation:
                @classmethod
                def field(cls):
                    return cls
        """,
        "jobs/__init__.py": "",
        "jobs/daily.py": """
            import etl
            from etl.schema import Mutation


            def run(df):
                Mutation.field()  # a method its class has
                return etl.load_prices()  # re-exported by the package
        """,
        "jobs/weekly.py": """
            from etl.lake import Lake


            def run():
                return Lake()
        """,
        "jobs/hourly.py": """
            from etl.schema import Mutation


            class Hourly(Mutation):
                pass


            def run():
                Hourly.field()  # a method it inherits
        """,
    }
    graph = _scan(tmp_path, files).graph
    daily, hourly = (
        next(j.id for j in graph.jobs.values() if j.name == f"jobs/{name}.py") for name in ("daily", "hourly")
    )
    assert graph.uses[daily] == ("etl.lake.load_prices", "etl.schema.Mutation.field"), "through etl/__init__.py"
    assert graph.calls[daily] == ("etl.lake.load_prices",), "field() does nothing with data"
    assert hourly not in graph.calls and hourly not in graph.uses, "a class of its own module, run as it is"
    weekly = next(j.id for j in graph.jobs.values() if j.name == "jobs/weekly.py")
    assert graph.uses[weekly] == ("etl.lake.Lake",) and weekly not in graph.calls, (
        "it creates a class, calls none of it"
    )
