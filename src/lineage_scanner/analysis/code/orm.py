"""What code does to tables through SQLAlchemy models: the queries, inserts, updates and deletes it writes in Python.

``db.query(User).filter(User.email == email).first()`` reads the table of ``User``, its rows chosen by ``email``;
``User(name=...)`` inserts, ``user.name = ...`` and ``query.update({...})`` update, ``db.delete(user)`` and
``query.delete()`` delete. :class:`OrmInterpreter` walks the events of a module in evaluation order and tracks
which names and calls stand for a query or for rows of a model, so it knows the table behind ``user`` and ``query``.
The 2.0 style (``select`` / ``insert`` / ``update`` / ``delete`` of a model, run by ``execute``), ``session.get``,
Flask-SQLAlchemy's ``User.query`` and SQLModel's ``session.exec``, ``Item.model_validate(...)`` (a new row) and
``item.sqlmodel_update(...)`` are read alike.

A query is one access, whatever the calls that build it. It lists the columns the code uses
(:data:`~lineage_scanner.domain.models.COLUMNS_ATTRIBUTE`): those it selects, or of the rows it loads the
attributes the code reads (``user.name``), and what chooses them
(:data:`~lineage_scanner.domain.models.CONDITION_ATTRIBUTE`). Rows handed on as a whole - returned, passed to a
function - are a use of the whole table. Only names that resolve to a model of the repository count, so any other
``.query()`` or ``.delete()`` is left alone.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import Final

from lineage_scanner.analysis.code.application import OrmModel
from lineage_scanner.analysis.code.model import Argument, Assignment, CallSite, CodeModel, Return
from lineage_scanner.domain.linkage import ORM_DETECTOR
from lineage_scanner.domain.models import (
    COLUMNS_ATTRIBUTE,
    CONDITION_ATTRIBUTE,
    Access,
    AccessMode,
    Confidence,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.domain.redaction import evidence

_STATEMENTS: Final = {"select": "SELECT", "insert": "INSERT", "update": "UPDATE", "delete": "DELETE"}
_STATEMENT_MODULES: Final = ("sqlalchemy", "sqlmodel")
_CONDITIONS: Final = frozenset({
    "filter", "filter_by", "where", "having", "order_by", "group_by", "join", "outerjoin", "with_entities",
    "add_columns", "distinct", "select_from", "on_conflict_do_update",
})  # fmt: skip
_EXECUTORS: Final = frozenset({"execute", "scalar", "scalars", "exec", "stream", "stream_scalars"})
_VALIDATORS: Final = frozenset({"model_validate", "from_orm", "parse_obj", "validate"})
"""SQLModel's constructors of a row from data (``Item.model_validate(item_in, update={...})``)."""
_UPDATES: Final = frozenset({"sqlmodel_update"})
_IDENTIFIER: Final = re.compile(r"[A-Za-z_][\w.]*")


@dataclass(slots=True)
class _Read:
    """A query of one model, as the calls that build it and the uses of its rows complete it."""

    model: OrmModel
    call: CallSite
    whole: bool
    """It selects rows of the model, not some of its columns."""
    columns: dict[str, None] = field(default_factory=dict)
    condition: dict[str, None] = field(default_factory=dict)
    escapes: bool = False
    """Its rows are handed on as a whole."""


@dataclass(frozen=True, slots=True)
class _Rows:
    """A query of a model, or rows it returned (``statement``: an insert, update or delete not executed yet)."""

    model: OrmModel
    statement: str = "SELECT"
    columns: tuple[str, ...] = ()
    """What the statement sets."""
    condition: tuple[str, ...] = ()
    read: _Read | None = field(default=None, compare=False)
    """The query the rows come from (``None``: a new row, a parameter)."""

    @property
    def whole(self) -> bool:
        return self.read is None or self.read.whole


@dataclass(slots=True)
class OrmUses:
    """The accesses of a module through its models, and how taint passes through its queries."""

    calls: dict[int, list[Access]] = field(default_factory=lambda: defaultdict(list))
    assignments: dict[int, list[Access]] = field(default_factory=lambda: defaultdict(list))
    queries: dict[int, int | str | None] = field(default_factory=dict)
    """Calls that build a query -> the call or name they extend (``None``: they start one). Their arguments choose
    rows: they are no data of the result."""
    explained: set[int] = field(default_factory=set)
    """Calls that build or run a query of a model: nothing else is to be found in them."""

    @property
    def accesses(self) -> list[Access]:
        return [a for group in (*self.calls.values(), *self.assignments.values()) for a in group]


class OrmInterpreter:
    def __init__(
        self,
        code: CodeModel,
        job: Job,
        path: str,
        resolver: DatasetResolver,
        model_of: Callable[[str], OrmModel | None],
    ) -> None:
        self._code = code
        self._job = job
        self._path = path
        self._resolver = resolver
        self._lookup = model_of
        self._known: dict[str, OrmModel | None] = {}
        self._calls: dict[int, _Rows] = {}
        self._names: dict[tuple[str, str], _Rows] = {}
        self._scope = ""  # of the event at hand
        self._aliases: dict[tuple[str, str], OrmModel] = {}  # Manager = aliased(User)
        self._sites: dict[int, CallSite] = {c.id: c for c in code.calls}
        self._reads: dict[tuple[str, int, int], _Read] = {}  # by table and position: a chain is one expression
        self.uses = OrmUses()

    def run(self) -> OrmUses:
        for function in self._code.functions:
            for parameter, annotation in function.annotations:
                models = (self._model(name) for name in _IDENTIFIER.findall(annotation))
                model = next((m for m in models if m is not None), None)
                if model is not None:
                    self._names[(function.scope, parameter)] = _Rows(model)
        for event in self._code.events():
            self._scope = event.scope
            if isinstance(event, CallSite):
                self._on_call(event)
                for argument in event.arguments:
                    self._use(event.scope, argument.names, argument.inputs)
            elif isinstance(event, Assignment):
                self._use(event.scope, event.names, () if self._value(event) else event.inputs, bound=True)
                self._on_assignment(event)
            elif isinstance(event, Return):
                self._use(event.scope, event.names, event.inputs)
        for read in self._reads.values():
            self._finish(read)
        return self.uses

    def _use(self, scope: str, names: Iterable[str], inputs: Iterable[int], *, bound: bool = False) -> None:
        """Rows a name or a call stands for are used: some attributes, or all of them where they are handed on."""
        names = sorted(names)  # a set: in an order that does not change from run to run
        for name in names:
            base, _, attribute = name.partition(".")
            rows = self._names.get((scope, base))
            if rows is None or rows.read is None:
                continue
            column = rows.model.column(attribute) if attribute else None
            if column is not None:
                rows.read.columns[column] = None
            elif not attribute and not bound and not any(n.startswith(f"{name}.") for n in names):
                rows.read.escapes = True
        for call_id in inputs:
            rows = self._calls.get(call_id)
            if rows is not None and rows.read is not None and call_id not in self.uses.queries:
                rows.read.escapes = True

    def _finish(self, read: _Read) -> None:
        """The access of a query, once every use of it is known."""
        used = () if read.whole and read.escapes else tuple(read.columns or read.condition) or read.model.key
        self._record(read.call, read.model, "SELECT", used, tuple(read.condition))

    # ------------------------------------------------------------- events
    def _on_call(self, call: CallSite) -> None:
        head, _, method = call.callee.rpartition(".")
        model = self._model(call.callee) if "()" not in call.callee else None
        if model is not None:  # a new row: User(name=...)
            columns = _columns(model, (a.keyword for a in call.arguments if a.keyword))
            self._record(call, model, "INSERT", () if _unpacks(call) else columns)
            self._calls[call.id] = _Rows(model)
            return
        model = self._model(head) if method in _VALIDATORS and "()" not in head else None
        if model is not None:  # Item.model_validate(item_in, update={"owner_id": ...}): a new row from data
            self._record(call, model, "INSERT")
            self._calls[call.id] = _Rows(model)
            return
        starts = method == "query" or (method in _STATEMENTS and head.split(".")[0] in _STATEMENT_MODULES)
        if starts and self._start(call, _STATEMENTS.get(method, "SELECT")):
            self.uses.explained.add(call.id)
            return
        receiver = self._receiver(call)
        if receiver is None and method == "select_from" and self._start(call, "SELECT", counts=True):
            self.uses.explained.add(call.id)  # select(func.count()).select_from(Item)
            return
        if receiver is None and ".query" in call.callee:
            receiver = self._flask_query(call)
        if receiver is not None:
            self.uses.explained.add(call.id)
            self._extend(call, method, *receiver)
            return
        row = self._argument_rows(call)
        if method == "delete" and row is not None and len(call.arguments) == 1:  # db.delete(user)
            self._record(call, row.model, "DELETE")
        elif call.callee == "setattr" and row is not None:
            literal = call.arguments[1].value if len(call.arguments) > 1 else None
            self._record(call, row.model, "UPDATE", _columns(row.model, [literal] if literal else []))
        elif method == "get" and call.arguments and (model := self._model(call.arguments[0].expression)) is not None:
            self._calls[call.id] = _Rows(model, read=self._read(call, model, whole=True))  # db.get(User, id)
        elif method in _EXECUTORS and row is not None:
            self.uses.explained.add(call.id)
            if row.statement != "SELECT":
                self._record(call, row.model, row.statement, row.columns, row.condition)
            self._calls[call.id] = replace(row, statement="SELECT")

    def _start(self, call: CallSite, statement: str, *, counts: bool = False) -> bool:
        """``db.query(User)``, ``select(User.id, User.name)``, ``update(User)``: whether it names a model (``counts``:
        it is a statement selecting from models, not their rows)."""
        named = self._named_columns(call.arguments)
        whole = [m for a in call.arguments if (m := self._model(a.expression)) is not None and not counts]
        if counts:
            named.update({m: {} for a in call.arguments if (m := self._model(a.expression)) is not None})
        if not named and not whole:
            return False
        self.uses.queries[call.id] = None
        models = list(dict.fromkeys([*whole, *named]))
        reads: list[_Read] = []
        for model in models if statement == "SELECT" else ():
            read = self._read(call, model, whole=model in whole)
            read.columns.update(named.get(model, {}))
            reads.append(read)
        self._calls[call.id] = _Rows(models[0], statement, read=reads[0] if reads else None)
        return True

    def _read(self, call: CallSite, model: OrmModel, *, whole: bool) -> _Read:
        """The query of ``model`` the call is part of."""
        key = (model.name, call.line, call.column)
        read = self._reads.setdefault(key, _Read(model, call, whole))
        read.whole = read.whole or whole
        return read

    def _extend(self, call: CallSite, method: str, rows: _Rows, source: int | str) -> None:
        """A method of a query: what it filters, sets or deletes, and the rows it returns."""
        if method in _CONDITIONS:
            named = self._named_columns(call.arguments)
            by_name = _columns(rows.model, (a.keyword for a in call.arguments if a.keyword))
            if method == "filter_by" and by_name:
                named.setdefault(rows.model, {}).update(dict.fromkeys(by_name))
            self.uses.queries[call.id] = source
            for other, used in named.items():
                if rows.statement == "SELECT" or other is not rows.model:
                    read = rows.read if other is rows.model and rows.read else self._read(call, other, whole=False)
                    read.condition.update(used)
            own = tuple(named.get(rows.model, ()))
            self._calls[call.id] = replace(rows, condition=tuple(dict.fromkeys((*rows.condition, *own))))
        elif method == "values":
            self._calls[call.id] = replace(rows, columns=self._set_columns(rows.model, call.arguments))
        elif method == "delete" and rows.statement == "SELECT" and rows.whole:
            self._record(call, rows.model, "DELETE", condition=rows.condition)
        elif method == "update" and rows.statement == "SELECT" and call.arguments:
            columns = self._set_columns(rows.model, call.arguments)
            self._record(call, rows.model, "UPDATE", columns, rows.condition)
        elif method in _UPDATES and isinstance(source, str):  # db_user.sqlmodel_update(user_data)
            self._record(call, rows.model, "UPDATE", self._set_columns(rows.model, call.arguments[:1]))
        else:
            self._calls[call.id] = rows

    def _on_assignment(self, event: Assignment) -> None:
        value = self._value(event)
        aliased = self._aliased(event)
        for target in event.targets:
            base, _, attribute = target.rpartition(".")
            if aliased is not None:
                self._aliases[(event.scope, target)] = aliased
            else:
                self._aliases.pop((event.scope, target), None)
            if not base:
                if value is not None and len(event.targets) == 1:
                    self._names[(event.scope, target)] = value
                else:
                    self._names.pop((event.scope, target), None)
                continue
            row = self._names.get((event.scope, base))
            column = row.model.column(attribute) if row is not None else None
            if row is not None and column is not None:  # user.name = ...
                text = f"{target} = {event.value!r}" if event.value is not None else f"{target} = ..."
                location = SourceLocation(self._path, event.line)
                access = self._access(row.model, "UPDATE", location, event.scope, text, (column,))
                if access is not None:
                    self.uses.assignments[event.id].append(access)

    # ------------------------------------------------------------- lookups
    def _value(self, event: Assignment) -> _Rows | None:
        """The rows a name is bound to: those of the one call, or of the one name, its value is."""
        if len(event.inputs) == 1:
            return self._calls.get(next(iter(event.inputs)))
        if not event.inputs and len(event.names) == 1:
            return self._names.get((event.scope, next(iter(event.names))))
        return None

    def _aliased(self, event: Assignment) -> OrmModel | None:
        """The model names are bound to a second time (``a, b = aliased(User), aliased(User)``)."""
        models: set[OrmModel | None] = set()
        for call_id in event.inputs:
            site = self._sites.get(call_id)
            alias = site is not None and site.callee.rpartition(".")[2] == "aliased" and site.arguments
            models.add(self._model(site.arguments[0].expression) if site is not None and alias else None)
        return models.pop() if len(models) == 1 else None

    def _receiver(self, call: CallSite) -> tuple[_Rows, int | str] | None:
        """The query a method is called on: the call before it in the chain, or the name that holds it."""
        chain = call.callee.rpartition(".")[0]
        if not call.via_attribute:
            return None
        if chain.endswith("()"):
            before = chain.removesuffix("()").rpartition(".")[2]
            for call_id in sorted(call.inputs):  # the receiver is evaluated before the arguments
                site = self._sites.get(call_id)
                if site is not None and site.callee.rpartition(".")[2] == before:
                    return (self._calls[call_id], call_id) if call_id in self._calls else None
        passed = {name for argument in call.arguments for name in argument.names}
        names = [n for n in call.names if "." not in n and (call.scope, n) in self._names]
        for name in sorted(names, key=lambda n: (n in passed, n)):
            if name not in passed or chain == name or chain.endswith("()"):
                return self._names[(call.scope, name)], name
        return None

    def _flask_query(self, call: CallSite) -> tuple[_Rows, int | str] | None:
        """``User.query.filter_by(...)``: a query of the whole model."""
        owner, _, rest = call.callee.partition(".query")
        model = self._model(owner) if rest.startswith((".", "()")) else None
        if model is None:
            return None
        return _Rows(model, read=self._read(call, model, whole=True)), owner

    def _argument_rows(self, call: CallSite) -> _Rows | None:
        """The rows or the statement the first argument is."""
        if not call.arguments:
            return None
        first = call.arguments[0]
        if len(first.inputs) == 1:
            return self._calls.get(next(iter(first.inputs)))
        return self._names.get((call.scope, first.expression.strip()))

    def _model(self, name: str) -> OrmModel | None:
        alias = self._aliases.get((self._scope, name))
        if alias is not None:
            return alias
        if name not in self._known:
            head, separator, rest = name.partition(".")
            qualified = f"{self._code.imports.get(head, head)}{separator}{rest}"
            valid = _IDENTIFIER.fullmatch(name) is not None
            self._known[name] = self._lookup(qualified) if valid else None
        return self._known[name]

    def _named_columns(self, arguments: Iterable[Argument]) -> dict[OrmModel, dict[str, None]]:
        """The columns arguments name, by model (``User.email``; a relationship is none)."""
        found: dict[OrmModel, dict[str, None]] = {}
        for argument in arguments:
            for name in sorted(argument.names | self._names_within(argument.inputs)):
                owner, _, attribute = name.rpartition(".")
                model = self._model(owner) if owner else None
                column = model.column(attribute) if model is not None else None
                if model is not None and column is not None:
                    found.setdefault(model, {})[column] = None
        return found

    def _names_within(self, inputs: Iterable[int]) -> set[str]:
        """What the calls in an expression name (``func.count(User.id)``), but for queries: they have their own."""
        found: set[str] = set()
        pending, seen = list(inputs), set[int]()
        while pending:
            call_id = pending.pop()
            site = self._sites.get(call_id)
            if site is None or call_id in seen or call_id in self.uses.queries or call_id in self._calls:
                continue
            seen.add(call_id)
            found |= site.names
            pending.extend(site.inputs)
        return found

    def _set_columns(self, model: OrmModel, arguments: Iterable[Argument]) -> tuple[str, ...]:
        """The columns ``update({User.name: ..., "email": ...})`` or ``values(name=...)`` sets."""
        arguments = list(arguments)
        named = self._named_columns(arguments).get(model, {})
        keys = [k for a in arguments for k in ((a.keyword,) if a.keyword else a.literals) if k]
        return tuple(dict.fromkeys((*named, *_columns(model, keys))))

    # ------------------------------------------------------------ findings
    def _record(
        self,
        call: CallSite,
        model: OrmModel,
        statement: str,
        columns: tuple[str, ...] = (),
        condition: tuple[str, ...] = (),
    ) -> None:
        location = SourceLocation(self._path, call.line, call.column)
        access = self._access(model, statement, location, call.scope, call.text or call.callee, columns, condition)
        if access is not None:
            self.uses.calls[call.id].append(access)

    def _access(
        self,
        model: OrmModel,
        statement: str,
        location: SourceLocation,
        scope: str,
        text: str,
        columns: tuple[str, ...] = (),
        condition: tuple[str, ...] = (),
    ) -> Access | None:
        dataset = self._resolver.table(model.table)
        if dataset is None:
            return None
        attributes = {"scope": scope, "statement": statement, "model": model.name.rpartition(".")[2]}
        if columns:
            attributes[COLUMNS_ATTRIBUTE] = ",".join(columns)
        if condition:
            attributes[CONDITION_ATTRIBUTE] = ",".join(condition)
        mode = AccessMode.READ if statement == "SELECT" else AccessMode.WRITE
        return Access(
            dataset, mode, self._job, location, ORM_DETECTOR, Confidence.HIGH, evidence(text),
            freeze_attributes(attributes),
        )  # fmt: skip


def _unpacks(call: CallSite) -> bool:
    """The call is given ``**values``: which keywords, only runtime knows."""
    names = {name for argument in call.arguments for name in argument.names}
    inputs = {call_id for argument in call.arguments for call_id in argument.inputs}
    return bool(call.names - names or call.inputs - inputs)


def _columns(model: OrmModel, attributes: Iterable[str | None]) -> tuple[str, ...]:
    """The columns of the attributes that are some."""
    columns: Mapping[str, str] = dict(model.columns)
    return tuple(dict.fromkeys(columns[a] for a in attributes if a is not None and a in columns))
