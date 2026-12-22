"""An endpoint of a web application: the function that handles it, or the action of a framework it is."""

from __future__ import annotations

from dataclasses import dataclass

from lineage_scanner.analysis.code.dependencies import GivenRow
from lineage_scanner.analysis.code.payload_models import Fields
from lineage_scanner.domain.models import unique_fields


@dataclass(frozen=True, slots=True)
class Save:
    """A row a handler stores through a form or a serializer of the code base (Django's ``form.save()``, Django REST
    framework's ``serializer.save()``): of the form's or the serializer's model, from the fields it is filled with."""

    model: str
    statement: str
    """``INSERT``, or ``UPDATE`` where the form or the serializer is given the row (``instance``)."""
    fields: Fields
    line: int


@dataclass(frozen=True, slots=True)
class Route:
    module: str
    function: str
    """Qualified name of the handler (``app.api.users.list_users``; ``views.ItemViewSet.list``: a generic action)."""
    methods: tuple[str, ...]
    path: str
    inputs: tuple[str, ...] = ()
    """Parameters that carry the request: path and query parameters, the body."""
    parameters: Fields = ()
    """The path and query parameters, as attributes of the API."""
    request: Fields = ()
    """The fields of the body."""
    response: Fields = ()
    """The fields of what the handler returns."""
    summary: str = ""
    """The first line of the handler's docstring."""
    model: str = ""
    """The model of a view of Django (its ``queryset``, ``model``, its serializer's ``Meta.model``): what a generic
    action of the framework runs ``statement`` on, what ``self.get_queryset()`` queries in a method of the view."""
    statement: str = ""
    """What a generic action does to ``model`` (``""``: a function of the code base handles the route)."""
    line: int = 0
    """Where the view of a generic action is declared."""
    saves: tuple[Save, ...] = ()
    reply: str = ""
    """The parameter a handler answers with (Express's ``res``); ``""``: it returns the response."""
    rows: tuple[GivenRow, ...] = ()
    """What the handler returns of the rows its dependencies give it (FastAPI's ``Depends(get_current_user)``)."""

    @property
    def fields(self) -> Fields:
        """The attributes of the endpoint: what it returns and is sent."""
        return unique_fields((*self.response, *self.request))
