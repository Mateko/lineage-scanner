"""What code does to tables through models of SQLAlchemy and Django: the queries, inserts, updates and deletes it
writes in Python.

``db.query(User).filter(User.email == email).first()`` reads the table of ``User``, its rows chosen by ``email``;
``User(name=...)`` inserts, ``user.name = ...`` and ``query.update({...})`` update, ``db.delete(user)`` and
``query.delete()`` delete. :class:`OrmInterpreter` walks the events of a module in evaluation order and tracks
which names and calls stand for a query or for rows of a model, so it knows the table behind ``user`` and ``query``.
The 2.0 style (``select`` / ``insert`` / ``update`` / ``delete`` of a model, run by ``execute``), ``session.get``,
Flask-SQLAlchemy's ``User.query`` and SQLModel's ``session.exec``, ``Item.model_validate(...)`` (a new row) and
``item.sqlmodel_update(...)`` are read alike.

Django's queries start at a manager of a model (``Check.objects.filter(project__owner=user)``) or of the rows a row
refers to (``check.ping_set.all()``, ``order.tags.add(tag)``), and at ``get_object_or_404``; their lookups name the
columns that choose rows, of the tables they join too. ``create``, ``update``, ``delete``, ``get_or_create`` and
``bulk_create`` write, ``check.save()`` updates every column (``update_fields``: those), ``Check(...)`` is a new row.
In the methods of a model, ``self`` is a row of it.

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

from lineage_scanner.analysis.code.application import OrmModel, Returned
from lineage_scanner.analysis.code.model import Argument, Assignment, CallSite, CodeModel, Return
from lineage_scanner.domain.linkage import DJANGO_DETECTOR, ORM_DETECTOR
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
from lineage_scanner.schemas.orm.model import Framework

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

_DJANGO_MANAGERS: Final = frozenset({"_default_manager", "_base_manager"})
_DJANGO_CHOOSE: Final = frozenset({
    "filter", "exclude", "get", "get_or_create", "update_or_create", "order_by", "distinct", "latest", "earliest",
    "annotate", "aggregate", "alias", "in_bulk", "aget", "aget_or_create", "aupdate_or_create", "alatest", "aearliest",
    "aaggregate", "ain_bulk",
})  # fmt: skip
"""Methods of a query whose keywords and field names choose or order rows."""
_DJANGO_KEYWORDS: Final = frozenset({
    "filter", "exclude", "get", "get_or_create", "update_or_create", "aget", "aget_or_create", "aupdate_or_create",
})  # fmt: skip
"""Methods of a query whose keywords are its lookups (the strings of others name fields: ``order_by("-created")``)."""
_DJANGO_COLUMNS: Final = frozenset({"values", "values_list", "only"})
_DJANGO_RELATED: Final = frozenset({"select_related", "prefetch_related"})
_DJANGO_ROW: Final = frozenset({"get", "first", "last", "latest", "earliest", "aget", "afirst", "alast"})
"""Methods of a query that return one row."""
_DJANGO_PAIR: Final = frozenset({"get_or_create", "update_or_create", "aget_or_create", "aupdate_or_create"})
"""Methods of a query that return a row and whether it is new."""
_DJANGO_SHORTCUTS: Final = frozenset({"get_object_or_404", "get_list_or_404", "aget_object_or_404"})
_DJANGO_OPTIONS: Final = frozenset({"defaults", "create_defaults", "flat", "named", "field_name", "using"})
"""Keywords of the methods of a query that are no lookups."""
_MAX_LOOKUP: Final = 6
_KEYWORDS_UNPACKED: Final = re.compile(r"[(,]\s*\*\*")
_DJANGO_LINKS: Final = {"add": "INSERT", "create": "INSERT", "set": "INSERT", "remove": "DELETE", "clear": "DELETE"}
"""Methods of the rows a many-to-many relation reaches: what they do to the table that joins them (of the rows a
foreign key reaches, but ``create``: an update of that key)."""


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
    executed: bool = False
    """It is the condition of an update or delete, not a read of its own (Django's ``filter(...).update(...)``)."""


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
    new: bool = False
    """A row not in its table yet (``Check(...)``): what is set on it is inserted."""
    pair: bool = False
    """``(row, created)`` of Django's ``get_or_create``."""
    through: OrmModel | None = None
    """The model of the table that joins the rows of a many-to-many relation to the row they are reached from."""
    one: bool = False
    """One row of a query (Django's ``get``), not the query."""
    origin: OrmModel | None = None
    """The model of the row a related manager is of (``check`` of ``check.tags``)."""

    @property
    def whole(self) -> bool:
        return self.read is None or self.read.whole


@dataclass(frozen=True, slots=True)
class View:
    """What ``self`` serves in a method of a view of Django: the view's model, and the columns ``self.get_object()``
    looks its row up by (Django REST framework's ``lookup_field``)."""

    model: OrmModel
    lookup: tuple[str, ...]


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
        views: Mapping[str, View] | None = None,
        returned_of: Callable[[str], Returned | None] | None = None,
        generic: frozenset[str] = frozenset(),
    ) -> None:
        self._code = code
        self._views = views or {}
        """Methods of views (``ItemViewSet.archive``) -> what ``self`` serves in them."""
        self._returned_of = returned_of
        self._generic = generic
        """Classes of views whose queries a framework runs (Django REST framework's ``list`` of ``queryset``)."""
        self._bound = {next(iter(a.inputs)) for a in code.assignments if len(a.inputs) == 1}
        """Calls whose result is assigned to a name: those that may return a row."""
        self._job = job
        self._path = path
        self._resolver = resolver
        self._lookup_model = model_of
        self._known: dict[str, OrmModel | None] = {}
        self._calls: dict[int, _Rows] = {}
        self._names: dict[tuple[str, str], _Rows] = {}
        self._scope = ""  # of the event at hand
        self._aliases: dict[tuple[str, str], OrmModel] = {}  # Manager = aliased(User)
        self._sites: dict[int, CallSite] = {c.id: c for c in code.calls}
        self._reads: dict[tuple[str, int, int], _Read] = {}  # by table and position: a chain is one expression
        self._targets: dict[str, OrmModel | None] = {}
        self._keyed: set[int] = set()  # calls of Django's ORM: a row given to them is its key
        self._functions: set[str] = set()
        self.uses = OrmUses()

    def run(self) -> OrmUses:
        self._functions = {"", *(f.scope for f in self._code.functions)}  # "": the module, run as it is imported
        for function in self._code.functions:
            for parameter, annotation in function.annotations:
                models = (self._model(name) for name in _IDENTIFIER.findall(annotation))
                model = next((m for m in models if m is not None), None)
                if model is not None:
                    self._names[(function.scope, parameter)] = _Rows(model)
            owner = self._model(function.class_name) if function.is_method and function.class_name else None
            if owner is not None and owner.framework is Framework.DJANGO and function.params[0] == "self":
                self._names[(function.scope, "self")] = _Rows(owner)  # a method of a model: self is a row of it
        for event in self._code.events():
            self._scope = event.scope
            if isinstance(event, CallSite):
                self._on_call(event)
                keyed = event.id in self._keyed
                for argument in event.arguments:
                    self._use(event.scope, argument.names, argument.inputs, keyed=keyed)
            elif isinstance(event, Assignment):
                self._use(event.scope, event.names, () if self._value(event) else event.inputs, bound=True)
                self._on_assignment(event)
            elif isinstance(event, Return):
                self._use(event.scope, event.names, event.inputs)
        for read in self._reads.values():
            self._finish(read)
        return self.uses

    def _use(
        self, scope: str, names: Iterable[str], inputs: Iterable[int], *, bound: bool = False, keyed: bool = False
    ) -> None:
        """Rows a name or a call stands for are used: some attributes, or all of them where they are handed on
        (``keyed``: to a query, which uses their key)."""
        names = sorted(names)  # a set: in an order that does not change from run to run
        for name in names:
            base, _, attribute = name.partition(".")
            rows = self._names.get((scope, base))
            if rows is None or rows.read is None:
                continue
            column = rows.model.column(attribute.partition(".")[0]) if attribute else None  # check.project.name
            if column is not None:
                rows.read.columns[column] = None
            elif not attribute and not bound and not any(n.startswith(f"{name}.") for n in names):
                self._handed(rows.read, rows.model, keyed=keyed)
        for call_id in inputs:
            rows = self._calls.get(call_id)
            if rows is not None and rows.read is not None and call_id not in self.uses.queries:
                self._handed(rows.read, rows.model, keyed=keyed)

    @staticmethod
    def _handed(read: _Read, model: OrmModel, *, keyed: bool) -> None:
        if keyed:
            read.columns.update(dict.fromkeys(model.key))
        else:
            read.escapes = True

    def _finish(self, read: _Read) -> None:
        """The access of a query, once every use of it is known (a Django query of the body of a view whose actions
        the framework does, ``queryset = Check.objects.all()``, is lazy: those actions run it, as their routes say)."""
        lazy = read.call.scope in self._generic and read.call.scope not in self._functions
        if read.executed or (read.model.framework is Framework.DJANGO and lazy):
            return
        used = () if read.whole and read.escapes else tuple(read.columns or read.condition) or read.model.key
        self._record(read.call, read.model, "SELECT", used, tuple(read.condition))

    # ------------------------------------------------------------- events
    def _on_call(self, call: CallSite) -> None:
        head, _, method = call.callee.rpartition(".")
        model = self._model(call.callee) if "()" not in call.callee else None
        if model is not None:  # a new row: User(name=...)
            columns = _columns(model, (a.keyword for a in call.arguments if a.keyword))
            self._record(call, model, "INSERT", () if _unpacks(call) else columns)
            self._calls[call.id] = _Rows(model, new=True)
            return
        model = self._model(head) if method in _VALIDATORS and "()" not in head else None
        if model is not None:  # Item.model_validate(item_in, update={"owner_id": ...}): a new row from data
            self._record(call, model, "INSERT")
            self._calls[call.id] = _Rows(model, new=True)
            return
        returned = self._returned(call)
        if returned is not None:  # check = get_check(request, code): the row a function of the code base returns
            self._calls[call.id] = _Rows(returned.model, one=True, pair=returned.first)
            return
        if self._django_start(call, head, method):
            self.uses.explained.add(call.id)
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
        if rows.model.framework is Framework.DJANGO:
            attribute = call.callee.rpartition(".")[0].rpartition(".")[2]
            if not (isinstance(source, str) and f"{source}.{attribute}" in call.names):  # check.data.update(...)
                self._django(call, method, rows, source)
        elif method in _CONDITIONS:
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
                first = value is not None and value.pair and target == event.targets[0]  # obj, created = ...
                if value is not None and (len(event.targets) == 1 or first):
                    self._names[(event.scope, target)] = replace(value, pair=False)
                else:
                    self._names.pop((event.scope, target), None)
                continue
            row = self._names.get((event.scope, base))
            column = row.model.column(attribute) if row is not None else None
            if row is not None and column is not None:  # user.name = ... (of a new row: what is inserted)
                text = f"{target} = {event.value!r}" if event.value is not None else f"{target} = ..."
                location = SourceLocation(self._path, event.line)
                statement = "INSERT" if row.new else "UPDATE"
                access = self._access(row.model, statement, location, event.scope, text, (column,))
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
            self._known[name] = self._lookup_model(qualified) if valid else None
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

    # ------------------------------------------------------------- Django
    def _django_start(self, call: CallSite, head: str, method: str) -> bool:
        """``Check.objects.<method>``, ``check.ping_set.<method>``, ``get_object_or_404(Check, ...)``, a query of the
        view in a method of a view."""
        view = self._views.get(call.scope)
        if view is not None and self._view_query(call, head, method, view):
            return True
        owner, _, attribute = head.rpartition(".")
        model = self._model(owner) if owner and "()" not in owner else None
        if model is not None and model.framework is Framework.DJANGO:
            if attribute in model.managers or attribute in _DJANGO_MANAGERS:
                self._django(call, method, _Rows(model), None)
                return True
            return False
        for name in sorted(call.names):  # check.ping_set.create(...), whatever check is bound to
            base, _, rest = name.partition(".")
            rows = self._names.get((call.scope, base)) if rest == attribute else None
            if rows is not None and rows.model.framework is Framework.DJANGO:
                related = self._related(rows.model, attribute)
                if related is not None:
                    self._django(call, method, related, base)
                return related is not None
        if "()" in head:
            return False
        if method in _DJANGO_SHORTCUTS and call.arguments:
            first = call.arguments[0]
            model = self._model(first.expression)
            found = _Rows(model) if model is not None else self._argument_rows(call)
            if found is None or found.model.framework is not Framework.DJANGO:
                return False
            self._django(call, "get" if method != "get_list_or_404" else "filter", found, None)
            return True
        return False

    def _returned(self, call: CallSite) -> Returned | None:
        """The row a call of a function of the code base returns, as the function's annotation says."""
        if self._returned_of is None or call.id not in self._bound or call.via_attribute:
            return None
        if not _IDENTIFIER.fullmatch(call.callee):
            return None
        return self._returned_of(self._code.imports.get(call.callee, call.callee))

    def _view_query(self, call: CallSite, head: str, method: str, view: View) -> bool:
        """``self.get_queryset()`` and ``self.queryset``: a query of the view's model, as its manager's would be;
        ``self.get_object()``: the row of it the request names; ``self.filter_queryset(query)``: that query."""
        if head == "self.queryset" or (head == "self" and method == "get_queryset"):
            self._django(call, "all" if head == "self" else method, _Rows(view.model), None)
            return True
        if head == "self" and method == "get_object":
            self._django(call, "get", _Rows(view.model, condition=view.lookup), None)
            return True
        rows = self._argument_rows(call) if head == "self" and method == "filter_queryset" else None
        if rows is None or rows.model is not view.model:
            return False
        first = call.arguments[0]
        self.uses.queries[call.id] = next(iter(first.inputs)) if first.inputs else first.expression.strip()
        self._calls[call.id] = rows
        return True

    def _related(self, model: OrmModel, attribute: str) -> _Rows | None:
        """The rows of another model a row reaches by ``attribute`` (``check.ping_set``, ``order.tags``)."""
        relation = model.relation(attribute)
        target = self._target(relation.target) if relation is not None and relation.many else None
        if relation is None or target is None:
            return None
        if relation.through:
            through = self._target(relation.through)
            return _Rows(target, condition=tuple(target.key), through=through, origin=model)
        return _Rows(target, condition=(relation.column,), origin=model)

    def _django(self, call: CallSite, method: str, rows: _Rows, source: int | str | None) -> None:
        """A method of a manager, a query or a row of a Django model: what it reads or writes, what it returns."""
        model = rows.model
        self._keyed.add(call.id)
        joined = (model, rows.origin) if rows.origin is not None else (model,)
        if rows.through is not None and method in _DJANGO_LINKS:  # order.tags.add(tag): rows of the joining table
            columns = _link_columns(rows.through, *joined)
            if method == "set":
                self._record(call, rows.through, "DELETE", condition=columns)
            self._record(call, rows.through, _DJANGO_LINKS[method], columns)
            if method == "create":
                self._record(call, model, "INSERT", self._keywords(model, call))
            return
        if rows.origin is not None and method in _DJANGO_LINKS and method != "create":
            self._record(call, model, "UPDATE", rows.condition)  # check.ping_set.add(ping): its foreign key
            return
        if method in ("create", "bulk_create", "acreate", "abulk_create"):
            columns = self._keywords(model, call) + (rows.condition if rows.read is None else ())
            unpacks = _KEYWORDS_UNPACKED.search(call.text) is not None
            self._record(call, model, "INSERT", () if unpacks else tuple(dict.fromkeys(columns)))
            self._calls[call.id] = _Rows(model)
            return
        if method in ("update", "aupdate") and not rows.new and not rows.one and (rows.read or source is None):
            self._executed(rows, source)
            self._record(call, model, "UPDATE", self._keywords(model, call), rows.condition)
            return
        if method in ("delete", "adelete"):
            self._executed(rows, source)
            if not rows.new:
                query = not rows.one and (rows.read is not None or source is None)
                self._record(call, model, "DELETE", condition=rows.condition if query else model.key)
            return
        if method in ("bulk_update", "abulk_update"):
            fields = call.arguments[1] if len(call.arguments) > 1 else call.argument(keyword="fields")
            self._record(call, model, "UPDATE", _columns(model, fields.literals if fields else ()))
            return
        if method in ("save", "asave"):
            if (rows.one or rows.read is None) and not rows.new and source is not None:  # every column, or those named
                fields = call.argument(keyword="update_fields")
                self._record(call, model, "UPDATE", _columns(model, fields.literals if fields else ()), model.key)
            return
        if method in ("refresh_from_db", "full_clean", "clean", "arefresh_from_db") or rows.new:
            return
        if rows.one and method not in _DJANGO_CHOOSE:  # a method of a row of a query
            return
        read = rows.read
        if read is None:
            if source is not None and rows.condition == ():  # a method of a row, not of a query
                return
            read = self._read(call, model, whole=True)
            if rows.through is not None:
                self._read(call, rows.through, whole=False).condition.update(
                    dict.fromkeys(_link_columns(rows.through, *joined))
                )
            read.condition.update(dict.fromkeys(rows.condition))
        self.uses.queries[call.id] = source
        aliasing = method in ("annotate", "aggregate", "alias")
        found = self._lookups(
            model, call, paths=method not in _DJANGO_KEYWORDS, keywords=not aliasing, joins=method in _DJANGO_RELATED
        )
        own = found.pop(model, {})
        if method in _DJANGO_COLUMNS:
            read.columns.update(own)
            read.whole = read.whole and method == "only"
        else:
            read.condition.update(own)
        for other, used in found.items():
            self._read(call, other, whole=method in _DJANGO_RELATED).condition.update(used)
        if method in _DJANGO_PAIR:
            defaults = call.argument(keyword="defaults")
            written = (*self._keywords(model, call), *_columns(model, defaults.literals if defaults else ()))
            self._record(call, model, "INSERT", tuple(dict.fromkeys(written)))
            if method.endswith("update_or_create"):
                self._record(call, model, "UPDATE", _columns(model, defaults.literals if defaults else ()), tuple(own))
        condition = tuple(dict.fromkeys((*rows.condition, *own)))
        one = method in _DJANGO_ROW or method in _DJANGO_PAIR
        self._calls[call.id] = _Rows(model, condition=condition, read=read, pair=method in _DJANGO_PAIR, one=one)

    def _executed(self, rows: _Rows, source: int | str | None) -> None:
        """The query of the same expression an update or delete runs is no read of its own."""
        if rows.read is not None and isinstance(source, int):
            rows.read.executed = True

    def _keywords(self, model: OrmModel, call: CallSite) -> tuple[str, ...]:
        """The columns the keywords of ``create(...)`` or ``update(...)`` set."""
        return _columns(model, (a.keyword for a in call.arguments if a.keyword))

    def _lookups(
        self, model: OrmModel, call: CallSite, *, paths: bool, keywords: bool = True, joins: bool = False
    ) -> dict[OrmModel, dict[str, None]]:
        """The columns lookups name (``project__owner=user``, ``Q(...)``, ``"-created"``), by model."""
        found: dict[OrmModel, dict[str, None]] = {}
        for argument in call.arguments:
            if argument.keyword and keywords and argument.keyword not in _DJANGO_OPTIONS:
                self._lookup(model, argument.keyword, found, joins=joins)
            elif paths and (argument.keyword is None or not keywords):
                for text in argument.literals:
                    self._lookup(model, text.lstrip("-?"), found, joins=joins)
        for site in self._within(call):
            if site.callee.rpartition(".")[2] == "Q":
                for argument in site.arguments:
                    if argument.keyword:
                        self._lookup(model, argument.keyword, found)
        return found

    def _within(self, call: CallSite) -> list[CallSite]:
        """The calls in the arguments of ``call`` that build no query."""
        found: list[CallSite] = []
        pending = [i for argument in call.arguments for i in argument.inputs]
        seen: set[int] = set()
        while pending:
            call_id = pending.pop()
            site = self._sites.get(call_id)
            if site is None or call_id in seen or call_id in self.uses.queries or call_id in self._calls:
                continue
            seen.add(call_id)
            found.append(site)
            pending.extend(site.inputs)
        return found

    def _lookup(
        self, model: OrmModel, path: str, found: dict[OrmModel, dict[str, None]], depth: int = 0, *, joins: bool = False
    ) -> None:
        """The columns a lookup names, of the tables it joins too (``project__owner__email``)."""
        head, _, rest = path.partition("__")
        if not head or depth > _MAX_LOOKUP:
            return
        if head == "pk":
            found.setdefault(model, {}).update(dict.fromkeys(model.key))
            return
        relation = model.relation(head, lookup=True)
        if relation is None:
            column = model.column(head)
            pointer = next((r for r in model.relations if r.own and r.attribute.endswith("_ptr")), None)
            parent = self._target(pointer.target) if column is None and pointer is not None else None
            if column is not None:
                found.setdefault(model, {})[column] = None
            elif pointer is not None and parent is not None:  # a field of the parent of a child of a model
                found.setdefault(model, {})[pointer.column] = None
                self._lookup(parent, path, found, depth + 1, joins=joins)
            return
        target = self._target(relation.target)
        own = found.setdefault(model, {})
        own.update(dict.fromkeys((relation.column,) if relation.own else model.key))
        if target is None:
            return
        following = rest.partition("__")[0]
        further = bool(target.column(following) or target.relation(following, lookup=True) or following == "pk")
        if relation.own and not joins and (not further or target.column(following) in target.key):
            return  # project=..., project__id=..., project__in=...: the column of the key
        joined = found.setdefault(target, {})
        if not relation.own and relation.column:
            joined[relation.column] = None
        through = self._target(relation.through) if relation.through else None
        if through is not None:
            found.setdefault(through, {}).update(dict.fromkeys(_link_columns(through, model, target)))
        if further:
            self._lookup(target, rest, found, depth + 1, joins=joins)

    def _target(self, name: str) -> OrmModel | None:
        """The model of a qualified name."""
        if name not in self._targets:
            self._targets[name] = self._lookup_model(name)
        return self._targets[name]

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
        detector = DJANGO_DETECTOR if model.framework is Framework.DJANGO else ORM_DETECTOR
        return Access(
            dataset, mode, self._job, location, detector, Confidence.HIGH, evidence(text),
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


def _link_columns(through: OrmModel, *models: OrmModel) -> tuple[str, ...]:
    """The columns of a table joining rows of ``models`` that refer to them."""
    names = {model.name for model in models}
    return tuple(dict.fromkeys(r.column for r in through.relations if r.own and r.target in names and r.column))
