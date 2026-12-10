"""Language-agnostic, low-priority heuristics.

These only fire when no specific rule matched and the *value* itself looks
right (SQL text, an absolute URL, a data-file path), which keeps them safe for
callees as generic as ``query`` or ``get``.
"""

from __future__ import annotations

from lineage_scanner.analysis.code.rules.catalog._dsl import (
    HTTP,
    READ,
    SQL,
    WRITE,
    CallRule,
    F,
    K,
    P,
    rule,
)
from lineage_scanner.domain.models import Confidence

RULES: tuple[CallRule, ...] = (
    rule(
        "generic.sql",
        ("*.query*", "*.execute*", "*.exec*", "*.prepare*", "*.sql", "*.raw*", "*.fromsql*", "*.select",
         "*.insert", "*.update", "*.delete", "*.statement", "*.unprepared", "*.fetch*", "*.read_sql*",
         "*.sql_query", "*.native*", "*.run_query", "*.runQuery", "*.run_sql", "query", "execute",
         "exec", "sql", "run_query", "runQuery", "executeSql", "execute_sql", "db_query"),
        K.TABLE,
        SQL,
        "{*}",
        filter=F.SQL,
        priority=P.GENERIC,
        confidence=Confidence.MEDIUM,
        description="Any call that receives a SQL statement",
    ),
    rule(
        "generic.http",
        ("*.get", "*.post", "*.put", "*.patch", "*.delete", "*.head", "*.request", "*.fetch", "*.urlopen",
         "*.send", "*.call", "*.invoke", "*.download", "*.getJson", "*.get_json", "*.getForObject"),
        K.API,
        HTTP,
        "{url|uri|endpoint|*}",
        filter=F.URL,
        priority=P.GENERIC,
        confidence=Confidence.MEDIUM,
        description="Any call that receives an absolute URL",
    ),
    rule(
        "generic.file_read",
        ("*read*", "*load*", "*open*", "*import*", "*parse*", "*fromfile*", "*from_file*", "*ingest*",
         "*Read*", "*Load*", "*Open*", "*Import*", "*Parse*", "*scan*", "*Scan*"),
        K.FILE,
        READ,
        "{path|file|filename|*}",
        filter=F.DATA_FILE,
        priority=P.GENERIC,
        confidence=Confidence.MEDIUM,
        description="Reader-like call receiving a data file path or object-store URI",
    ),
    rule(
        "generic.file_write",
        ("*write*", "*save*", "*dump*", "*export*", "*to_*", "*store*", "*persist*", "*upload*",
         "*Write*", "*Save*", "*Dump*", "*Export*", "*Store*", "*Persist*", "*Upload*", "*sink*"),
        K.FILE,
        WRITE,
        "{path|file|filename|*}",
        filter=F.DATA_FILE,
        priority=P.GENERIC,
        confidence=Confidence.MEDIUM,
        description="Writer-like call receiving a data file path or object-store URI",
    ),
)  # fmt: skip
