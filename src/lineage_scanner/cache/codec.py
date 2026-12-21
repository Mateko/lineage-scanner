"""A safe, compact serialisation of extraction results for the scan cache.

``pickle`` would be simpler, but a cache directory can be shared, restored by CI or tampered with, and
unpickling runs arbitrary code. This codec writes tagged JSON and only ever instantiates the whitelisted
value objects below, so a corrupt or hostile entry is at worst a cache miss.

Tags: ``{"$d": "Access", "v": [...]}`` dataclass (fields in declaration order), ``{"$e": "AccessMode", "v": "read"}``
enum, ``{"$t": [...]}`` tuple, ``{"$f": [...]}`` frozenset, ``{"$a": [[key, value], ...]}`` attributes; lists,
strings, numbers, booleans and ``None`` are plain JSON.
"""

from __future__ import annotations

import json
import zlib
from dataclasses import fields, is_dataclass
from enum import Enum
from typing import Any, Final

from lineage_scanner.analysis.code.application import OrmModel, Returned
from lineage_scanner.analysis.code.dagster_io import AssetStorage
from lineage_scanner.analysis.code.route import Route, Save
from lineage_scanner.analysis.sql.catalog import RelationSchema, SchemaOrigin
from lineage_scanner.domain.linkage import (
    AccessRef,
    CallRef,
    FunctionSummary,
    LinkArgument,
    LinkCall,
    ModuleLinkage,
    ParamRef,
    SymbolicWrite,
    TemplateAccess,
)
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    Attributes,
    ColumnMapping,
    Dataset,
    DatasetKind,
    DatasetSchema,
    Diagnostic,
    ExtractionResult,
    Flow,
    Job,
    SchemaField,
    Severity,
    SourceLocation,
    TransformationType,
)
from lineage_scanner.schemas.orm.model import Framework, Relation

_DATACLASSES: Final[dict[str, type[Any]]] = {
    cls.__name__: cls
    for cls in (
        Dataset,
        SourceLocation,
        Job,
        ColumnMapping,
        Access,
        Flow,
        Diagnostic,
        ExtractionResult,
        ParamRef,
        CallRef,
        AccessRef,
        TemplateAccess,
        SymbolicWrite,
        FunctionSummary,
        LinkArgument,
        LinkCall,
        ModuleLinkage,
        RelationSchema,
        AssetStorage,
        OrmModel,
        Returned,
        Relation,
        Route,
        Save,
        SchemaField,
        DatasetSchema,
    )
}
_ENUMS: Final[dict[str, type[Enum]]] = {
    cls.__name__: cls for cls in (DatasetKind, AccessMode, TransformationType, Severity, SchemaOrigin, Framework)
}
_FIELDS: Final = {name: tuple(f.name for f in fields(cls)) for name, cls in _DATACLASSES.items()}


class CodecError(ValueError):
    """Raised for payloads this codec did not write (or that were damaged)."""


def dumps(value: object) -> bytes:
    """Compressed JSON for ``value`` (a whitelisted value object, or containers of them)."""
    return zlib.compress(json.dumps(_encode(value), separators=(",", ":"), ensure_ascii=False).encode(), 6)


def loads(payload: bytes) -> Any:
    """Inverse of :func:`dumps`; raises :class:`CodecError` on anything unexpected."""
    try:
        return _decode(json.loads(zlib.decompress(payload)))
    except CodecError:
        raise
    except (ValueError, TypeError, KeyError, zlib.error, RecursionError) as error:
        raise CodecError(f"unreadable cache payload: {error}") from error


def _encode(value: object) -> object:
    if isinstance(value, Enum):  # before primitives: StrEnum / IntEnum members are also str / int
        name = type(value).__name__
        if _ENUMS.get(name) is not type(value):
            raise CodecError(f"enum not serialisable: {name}")
        return {"$e": name, "v": value.value}
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, Attributes):
        return {"$a": [[key, item] for key, item in value.items()]}
    if is_dataclass(value) and not isinstance(value, type):
        name = type(value).__name__
        if _DATACLASSES.get(name) is not type(value):
            raise CodecError(f"type not serialisable: {name}")
        return {"$d": name, "v": [_encode(getattr(value, field)) for field in _FIELDS[name]]}
    if isinstance(value, tuple):
        return {"$t": [_encode(item) for item in value]}
    if isinstance(value, frozenset):
        return {"$f": [_encode(item) for item in value]}
    if isinstance(value, list):
        return [_encode(item) for item in value]
    raise CodecError(f"value not serialisable: {type(value).__name__}")


def _decode(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode(item) for item in value]
    if not isinstance(value, dict):
        return value
    if "$d" in value:
        cls = _DATACLASSES.get(value["$d"])
        items = value.get("v")
        if cls is None or not isinstance(items, list) or len(items) != len(_FIELDS[value["$d"]]):
            raise CodecError(f"unknown or malformed type: {value.get('$d')!r}")
        return cls(*(_decode(item) for item in items))
    if "$e" in value:
        enum = _ENUMS.get(value["$e"])
        if enum is None:
            raise CodecError(f"unknown enum: {value['$e']!r}")
        return enum(value["v"])
    if "$t" in value:
        return tuple(_decode(item) for item in value["$t"])
    if "$f" in value:
        return frozenset(_decode(item) for item in value["$f"])
    if "$a" in value:
        return Attributes((str(key), str(item)) for key, item in value["$a"])
    raise CodecError("untagged object in payload")
