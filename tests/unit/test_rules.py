from __future__ import annotations

from pathlib import Path

import pytest

from lineage_scanner.analysis.code.model import Argument, Assignment, CallSite
from lineage_scanner.analysis.code.rules import (
    CallRule,
    ModeStrategy,
    Priority,
    RuleEngine,
    RuleLoadError,
    ValueFilter,
    builtin_assignment_rules,
    builtin_rules,
    load_rule_file,
    without_disabled,
)
from lineage_scanner.analysis.code.rules.engine import passes_filter, resolve_mode, resolve_targets
from lineage_scanner.domain.models import AccessMode, DatasetKind


def call(callee: str, *args: Argument, receiver: tuple[Argument, ...] = ()) -> CallSite:
    return CallSite(id=1, callee=callee, arguments=args, line=1, receiver_arguments=receiver)


def arg(value: str | None, position: int | None = 0, keyword: str | None = None, **kw: object) -> Argument:
    return Argument(value=value, position=None if keyword else position, keyword=keyword, **kw)  # type: ignore[arg-type]


def test_builtin_catalog_is_consistent() -> None:
    rules = builtin_rules()
    assert len(rules) > 250
    assert len({r.id for r in rules}) == len(rules), "rule ids must be unique"
    for rule in rules:
        assert rule.patterns, rule.id
        rule.regex  # noqa: B018 - compiles every pattern


def test_template_resolution_keywords_positions_and_receiver() -> None:
    rule = CallRule("t", ("*.get_object",), DatasetKind.OBJECT_STORE, target="s3://{Bucket}/{Key|1}")
    targets = resolve_targets(rule, call("s3.get_object", arg("b", keyword="Bucket"), arg("k", position=1)))
    assert [t.text for t in targets] == ["s3://b/k"]
    receiver_rule = CallRule("r", ("*.read_text",), DatasetKind.FILE, target="{^0}")
    receiver = (arg("cfg.json"),)
    assert resolve_targets(receiver_rule, call("pathlib.Path().read_text", receiver=receiver))[0].text == "cfg.json"


def test_template_expands_lists_and_partial_values() -> None:
    rule = CallRule("t", ("subscribe",), DatasetKind.STREAM, target="{0}")
    targets = resolve_targets(rule, call("subscribe", arg(None, values=("a", "b"))))
    assert [t.text for t in targets] == ["a", "b"]
    partial = CallRule("p", ("f",), DatasetKind.FILE, target="{dir}/{0}")
    (target,) = resolve_targets(partial, call("f", arg("x.csv")))
    assert target.text == "{dir}/x.csv" and not target.static


def test_any_argument_spec_uses_filter() -> None:
    rule = CallRule("sql", ("*.query",), DatasetKind.TABLE, ModeStrategy.SQL, "{*}", ValueFilter.SQL)
    targets = resolve_targets(rule, call("db.QueryContext", arg("ctx"), arg("SELECT a FROM b", position=1)))
    assert [t.text for t in targets] == ["SELECT a FROM b"]


def test_dynamic_targets_only_for_specific_rules() -> None:
    specific = CallRule("s", ("pandas.read_csv",), DatasetKind.FILE)
    generic = CallRule("g", ("*.read*",), DatasetKind.FILE, priority=Priority.GENERIC)
    dynamic_arg = arg(None, expression="path_var")
    (target,) = resolve_targets(specific, call("pandas.read_csv", dynamic_arg))
    assert target.text is None and target.expression == "path_var"
    assert resolve_targets(generic, call("x.read", dynamic_arg)) == ()


@pytest.mark.parametrize(
    ("value", "value_filter", "expected"),
    [
        ("https://h/x", ValueFilter.URL, True),
        ("/api/x", ValueFilter.URL, False),
        ("/api/x", ValueFilter.URL_OR_PATH, True),
        ("{BASE}/orders", ValueFilter.URL, True),
        ("jdbc:postgresql://h/db", ValueFilter.URI, True),
        ("data/x.parquet", ValueFilter.DATA_FILE, True),
        ("s3://b/k", ValueFilter.DATA_FILE, True),
        ("https://h/x.csv", ValueFilter.DATA_FILE, True),
        ("hello world.csv now", ValueFilter.DATA_FILE, False),
        ("schema.table", ValueFilter.TABLE, True),
        ("SELECT 1 FROM t", ValueFilter.SQL_OR_TABLE, True),
        ("/orders/{id}", ValueFilter.ROUTE, True),
        ("https://x/orders", ValueFilter.ROUTE, False),
    ],
)
def test_value_filters(value: str, value_filter: ValueFilter, expected: bool) -> None:
    assert passes_filter(value, value_filter) is expected


def test_modes() -> None:
    open_rule = CallRule("o", ("open",), DatasetKind.FILE, ModeStrategy.FILE_MODE, mode_arg="{mode|1}")
    assert resolve_mode(open_rule, call("open", arg("f"), arg("wb", position=1)))[0] is AccessMode.WRITE
    assert resolve_mode(open_rule, call("open", arg("f")))[0] is AccessMode.READ
    assert resolve_mode(open_rule, call("open", arg("f"), arg("r+", position=1)))[0] is AccessMode.READ_WRITE
    http = CallRule("h", ("*",), DatasetKind.API, ModeStrategy.HTTP_METHOD)
    assert resolve_mode(http, call("requests.post")) == (AccessMode.WRITE, "POST")
    assert resolve_mode(http, call("client.GetAsync")) == (AccessMode.READ, "GET")
    method_arg = CallRule("m", ("*",), DatasetKind.API, ModeStrategy.HTTP_METHOD, mode_arg="{method}")
    assert resolve_mode(method_arg, call("fetch", arg("u"), arg("DELETE", keyword="method")))[0] is AccessMode.WRITE


def test_engine_priority_tiers() -> None:
    engine = RuleEngine(builtin_rules(), builtin_assignment_rules())
    matches = engine.match(call("pandas.read_sql", arg("SELECT a FROM t")), "python")
    assert [m.rule.id for m in matches] == ["pandas.read_sql"]
    generic = engine.match(call("helper.runQuery", arg("SELECT a FROM t")), "java")
    assert [m.rule.id for m in generic] == ["generic.sql"]
    assert engine.match(call("helper.runQuery", arg("not sql")), "java") == []


def test_assignment_rules() -> None:
    engine = RuleEngine([], builtin_assignment_rules())
    declaration = Assignment(id=1, targets=("__tablename__",), value="trades")
    assert [r.id for r in engine.match_assignment(declaration, "python")] == ["orm.tablename"]
    sql_constant = Assignment(id=2, targets=("DAILY_SQL",), value="select * from t")
    assert [r.id for r in engine.match_assignment(sql_constant, "java")] == ["constant.sql"]


def test_user_rule_file(tmp_path: Path) -> None:
    path = tmp_path / "rules.yml"
    path.write_text(
        "rules:\n  - id: acme.prices\n    patterns: ['acme.load_prices']\n    kind: market_data\n"
        "    target: '{symbol|0}'\n    namespace: acme\nassignment_rules:\n  - id: acme.t\n    targets: [TBL]\n"
        "    kind: table\n"
    )
    call_rules, assignment_rules = load_rule_file(path)
    assert call_rules[0].namespace == "acme" and call_rules[0].priority == Priority.SPECIFIC
    assert assignment_rules[0].targets == ("TBL",)
    (tmp_path / "bad.yml").write_text("rules:\n  - id: x\n")
    with pytest.raises(RuleLoadError):
        load_rule_file(tmp_path / "bad.yml")
    assert [r.id for r in without_disabled(call_rules, ["acme.*"])] == []
