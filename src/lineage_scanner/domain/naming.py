"""Dataset naming: turn raw identifiers found in code into canonical datasets.

Naming follows the spirit of the OpenLineage naming conventions
(https://openlineage.io/docs/spec/naming): the namespace identifies the system
(``s3://bucket``, ``postgres``, ``https://api.host``) and the name identifies
the asset inside it. Credentials, query strings and fragments are always
dropped so that a URI can never leak a secret into a report.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Final
from urllib.parse import SplitResult, unquote, urlsplit

from lineage_scanner.domain.cloud import engine_table, from_arn, from_sqs_url, is_arn
from lineage_scanner.domain.models import Dataset, DatasetKind

DATA_FILE_EXTENSIONS: Final = frozenset(
    {
        ".csv", ".tsv", ".psv", ".parquet", ".pq", ".json", ".jsonl", ".ndjson", ".xlsx",
        ".xls", ".xlsm", ".feather", ".arrow", ".ipc", ".h5", ".hdf5", ".hdf", ".pkl",
        ".pickle", ".avro", ".orc", ".db", ".sqlite", ".sqlite3", ".duckdb", ".npy", ".npz",
        ".zarr", ".nc", ".netcdf", ".dta", ".sas7bdat", ".sav", ".rds", ".rdata", ".mat",
        ".dat", ".txt", ".xml", ".gz", ".zip", ".bz2", ".zst", ".delta", ".iceberg", ".joblib",
        ".lmdb", ".fst", ".qs", ".dbf", ".tick", ".bin",
    }
)  # fmt: skip

_DB_SCHEMES: Final[dict[str, str]] = {
    "postgres": "postgres", "postgresql": "postgres", "pgsql": "postgres", "psql": "postgres",
    "cockroachdb": "postgres", "timescaledb": "postgres", "mysql": "mysql", "mariadb": "mysql",
    "mssql": "sqlserver", "sqlserver": "sqlserver", "oracle": "oracle", "sqlite": "sqlite",
    "duckdb": "duckdb", "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
    "clickhouse": "clickhouse", "clickhouses": "clickhouse", "trino": "trino",
    "presto": "presto", "databricks": "databricks", "hive": "hive", "hive2": "hive",
    "impala": "impala", "teradata": "teradata", "teradatasql": "teradata", "db2": "db2",
    "ibm_db_sa": "db2", "mongodb": "mongodb", "mongodb+srv": "mongodb", "redis": "redis",
    "rediss": "redis", "cassandra": "cassandra", "elasticsearch": "elasticsearch",
    "opensearch": "opensearch", "neo4j": "neo4j", "bolt": "neo4j", "influxdb": "influxdb",
    "questdb": "questdb", "kdb": "kdb", "vertica": "vertica", "exasol": "exasol",
    "h2": "h2", "sybase": "sybase", "firebird": "firebird", "lmdb": "lmdb",
    "memcached": "memcached", "couchbase": "couchbase", "dynamodb": "dynamodb",
    "athena": "athena", "awsathena": "athena", "spanner": "spanner", "druid": "druid",
    "pinot": "pinot", "starrocks": "starrocks", "doris": "doris", "singlestoredb": "singlestore",
}  # fmt: skip
_STREAM_SCHEMES: Final[dict[str, str]] = {
    "kafka": "kafka", "amqp": "amqp", "amqps": "amqp", "nats": "nats", "mqtt": "mqtt",
    "mqtts": "mqtt", "pulsar": "pulsar", "pulsar+ssl": "pulsar", "kinesis": "kinesis",
    "ws": "ws", "wss": "wss", "zmq": "zmq", "sqs": "sqs", "pubsub": "pubsub",
}  # fmt: skip
_OBJECT_SCHEMES: Final[dict[str, str]] = {
    "s3": "s3", "s3a": "s3", "s3n": "s3", "gs": "gs", "gcs": "gs", "abfs": "abfs",
    "abfss": "abfss", "wasb": "wasbs", "wasbs": "wasbs", "az": "az", "adl": "adl",
    "hdfs": "hdfs", "oss": "oss", "dbfs": "dbfs", "r2": "r2", "minio": "s3", "cos": "cos",
}  # fmt: skip
_API_SCHEMES: Final = frozenset({"http", "https", "ftp", "ftps", "sftp", "grpc", "grpcs"})
_NO_USERINFO_SCHEMES: Final = frozenset({"abfs", "abfss", "wasb", "wasbs"})

_SCHEME_RE: Final = re.compile(r"^(?P<scheme>[a-zA-Z][a-zA-Z0-9+.\-]*)://(?P<rest>.*)$", re.DOTALL)
_JDBC_RE: Final = re.compile(r"^jdbc:(?P<sub>[a-zA-Z0-9]+)(?::(?P<rest>.*))?$", re.IGNORECASE)
_PDO_RE: Final = re.compile(
    r"^(?P<driver>mysql|pgsql|sqlite|sqlsrv|oci|odbc|dblib|firebird):(?P<rest>.+)$", re.IGNORECASE
)
_KV_CONN_RE: Final = re.compile(r"(?i)(?:^|;)\s*(?:server|data source|host|hostname|address|addr)\s*=\s*[^;]+")
_PG_KEYWORD_DSN_RE: Final = re.compile(r"(?i)(?:^|\s)host\s*=\s*\S+")
_GO_MYSQL_DSN_RE: Final = re.compile(r"@(?:tcp|unix)\((?P<host>[^)]*)\)/(?P<db>[\w\-${}]+)?")
_TEMPLATE_RE: Final = re.compile(r"__tpl_(?P<name>[A-Za-z0-9_]+?)__")
_IDENT_PART_RE: Final = re.compile(r'"[^"]*"|`[^`]*`|\[[^\]]*\]|[^.]+')
_TABLE_RE: Final = re.compile(r"^[\w$#@{}:\-]+(?:\.[\w$#@{}:\-]+){0,3}$")
_NUMERIC_SEGMENT: Final = re.compile(r"^\d+$")
_UUID_SEGMENT: Final = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_HEX_SEGMENT: Final = re.compile(r"^[0-9a-fA-F]{16,}$")
_PARAM_SEGMENT: Final = re.compile(r"^(?:\$\{(?P<a>[^}]*)\}|\{(?P<b>[^}]*)\}|:(?P<c>\w+)|<(?P<d>\w+)>)$")


def known_scheme(value: str) -> str | None:
    """Return the lower-cased URI scheme if ``value`` looks like a URI."""
    match = _SCHEME_RE.match(value.strip())
    if match:
        return match.group("scheme").lower()
    if _JDBC_RE.match(value.strip()):
        return "jdbc"
    if is_arn(value):
        return "arn"
    return None


def has_data_extension(value: str) -> bool:
    base = value.rsplit("?", 1)[0].lower().rstrip("/")
    suffixes = posixpath.basename(base).split(".")[1:]
    return any(f".{suffix}" in DATA_FILE_EXTENSIONS for suffix in suffixes)


def is_table_identifier(value: str) -> bool:
    return bool(_TABLE_RE.match(strip_identifier_quotes(value)))


def strip_identifier_quotes(value: str) -> str:
    return ".".join(part.strip('"`[]') for part in _split_identifier(value.strip()))


def decode_templates(value: str) -> str:
    """Turn ``__tpl_name__`` sentinels (used while parsing SQL) back into ``{name}``."""
    return _TEMPLATE_RE.sub(lambda m: "{" + m.group("name") + "}", value)


def normalize_table_name(value: str) -> str:
    """Canonical table name: unquoted parts lower-cased, quoted parts verbatim."""
    parts = []
    for raw in _split_identifier(decode_templates(value.strip())):
        if raw[:1] in {'"', "`", "["}:
            parts.append(raw[1:-1])
        else:
            parts.append(raw.lower())
    return ".".join(part for part in parts if part)


_SPECIAL_FILES: Final = frozenset({"/dev/null", "/dev/stdout", "/dev/stderr", "/dev/stdin", "-", "nul", "con"})


def normalize_path(value: str) -> str | None:
    path = value.strip().replace("\\", "/")
    if path.lower() in _SPECIAL_FILES:
        return None
    if path.lower().startswith("file://"):
        path = path[7:]
    if not path or "\n" in path:
        return None
    is_absolute = path.startswith("/")
    normalized = posixpath.normpath(path)
    if normalized in {".", "/"}:
        return None
    return normalized if is_absolute or not normalized.startswith("/") else normalized[1:]


def split_url(url: str) -> SplitResult:
    """``urlsplit`` for addresses with code in them, where brackets are no IPv6 host (``{apis[0].port}``)."""
    try:
        return urlsplit(url)
    except ValueError:
        scheme, _, rest = url.partition("://")
        location = re.split(r"[?#]", rest, maxsplit=1)[0]
        netloc, slash, path = location.replace("[", ".").replace("]", "").partition("/")
        return SplitResult(scheme.lower(), netloc, slash + path, "", "")


def templatize_url_path(path: str) -> str:
    """Replace ids in URL paths so ``/users/42`` and ``/users/7`` merge."""
    segments = []
    for segment in unquote(path).split("/"):
        param = _PARAM_SEGMENT.match(segment)
        if param:
            name = next(g for g in param.groups() if g is not None) or "param"
            segments.append("{" + name + "}")
        elif _NUMERIC_SEGMENT.match(segment):
            segments.append("{id}")
        elif _UUID_SEGMENT.match(segment):
            segments.append("{uuid}")
        elif _HEX_SEGMENT.match(segment):
            segments.append("{hash}")
        else:
            segments.append(segment)
    result = "/".join(segments)
    return result if result.startswith("/") else "/" + result


@dataclass(frozen=True, slots=True)
class DatasetResolver:
    """Factory that converts raw identifiers into canonical :class:`Dataset` objects."""

    sql_namespace: str = "warehouse"
    file_namespace: str = "file"

    def resolve(
        self,
        value: str,
        hint: DatasetKind = DatasetKind.UNKNOWN,
        *,
        system: str | None = None,
        namespace: str | None = None,
    ) -> Dataset | None:
        """Resolve ``value`` using ``hint`` as a fallback classification.

        A URI always wins over the hint: ``pd.read_csv("s3://b/k")`` is an
        object-store read even though the rule says "file".
        """
        value = value.strip().strip("'\"").strip()
        if not value or len(value) > 2048:
            return None
        if namespace:
            return Dataset(namespace, value, hint)
        from_uri = self.from_uri(value)
        if from_uri is not None:
            return from_uri
        from_conn = self.from_connection_string(value, system)
        if from_conn is not None:
            return from_conn
        return self._from_hint(value, hint, system)

    # ------------------------------------------------------------------ URIs
    def from_uri(self, value: str) -> Dataset | None:
        if value.startswith("arn:"):
            return from_arn(value)
        queue = from_sqs_url(value) if ".amazonaws.com" in value else None
        if queue is not None:
            return queue
        jdbc = _JDBC_RE.match(value)
        if jdbc:
            return self._from_jdbc(jdbc.group("sub").lower(), jdbc.group("rest") or "")
        match = _SCHEME_RE.match(value)
        if not match:
            return None
        raw_scheme = match.group("scheme").lower()
        scheme = raw_scheme if raw_scheme in _DB_SCHEMES else raw_scheme.split("+", 1)[0]
        if scheme in _OBJECT_SCHEMES:
            return self._object_store(scheme, match.group("rest"))
        if scheme in _API_SCHEMES:
            return self._api(scheme, match.group("rest"))
        if scheme == "file":
            path = normalize_path(match.group("rest"))
            return Dataset(self.file_namespace, path, DatasetKind.FILE) if path else None
        if scheme in _DB_SCHEMES:
            return self._database(_DB_SCHEMES[scheme], match.group("rest"))
        if scheme in _STREAM_SCHEMES:
            return self._stream(_STREAM_SCHEMES[scheme], match.group("rest"))
        return None

    def _object_store(self, scheme: str, rest: str) -> Dataset | None:
        bucket, _, key = rest.partition("/")
        if not bucket:
            return None
        canonical = _OBJECT_SCHEMES[scheme]
        if scheme not in _NO_USERINFO_SCHEMES:
            bucket = bucket.rsplit("@", 1)[-1]
        key = key.split("?", 1)[0]
        return Dataset(f"{canonical}://{bucket}", key.rstrip("/") or "/", DatasetKind.OBJECT_STORE)

    def _api(self, scheme: str, rest: str) -> Dataset | None:
        parts = split_url(f"{scheme}://{rest}")
        host = parts.netloc.rsplit("@", 1)[-1].lower()
        if not host:
            return None
        return Dataset(f"{scheme}://{host}", templatize_url_path(parts.path or "/"), DatasetKind.API)

    def _database(self, system: str, rest: str) -> Dataset:
        location, _, _ = rest.partition("?")
        location = location.split(";", 1)[0]
        netloc, _, path = location.partition("/")
        host = netloc.rsplit("@", 1)[-1]
        if system in {"sqlite", "duckdb", "lmdb", "h2"}:
            # sqlite:///relative.db  |  sqlite:////absolute/path.db
            file_path = normalize_path(path) if path else None
            return Dataset(system, file_path or host or ":memory:", DatasetKind.DATABASE)
        name = host + (f"/{path.rstrip('/')}" if path.strip("/") else "")
        return Dataset(system, name or "default", DatasetKind.DATABASE)

    def _stream(self, system: str, rest: str) -> Dataset:
        location = rest.split("?", 1)[0]
        netloc, _, path = location.partition("/")
        host = netloc.rsplit("@", 1)[-1]
        return Dataset(f"{system}://{host}", path.strip("/") or "/", DatasetKind.STREAM)

    def _from_jdbc(self, sub: str, rest: str) -> Dataset | None:
        if sub == "oracle":
            # jdbc:oracle:thin:@host:1521:SID  |  jdbc:oracle:thin:@//host:1521/svc
            target = rest.split("@", 1)[-1].lstrip("/")
            host, _, db = target.replace("/", ":").rpartition(":")
            return Dataset("oracle", f"{host}/{db}" if host else target, DatasetKind.DATABASE)
        if sub in {"sqlite", "h2", "duckdb", "derby", "hsqldb"}:
            return Dataset(sub, rest.removeprefix("//") or ":memory:", DatasetKind.DATABASE)
        if sub == "sqlserver":
            host, _, params = rest.removeprefix("//").partition(";")
            database = _kv_lookup(params, ("databasename", "database"))
            name = host + (f"/{database}" if database else "")
            return Dataset("sqlserver", name, DatasetKind.DATABASE)
        if rest.startswith("//"):
            system = _DB_SCHEMES.get(sub, sub)
            return self._database(system, rest[2:])
        nested = rest.split(":", 1)
        if len(nested) == 2 and nested[1].startswith("//"):
            return self._database(_DB_SCHEMES.get(nested[0], nested[0]), nested[1][2:])
        return Dataset(_DB_SCHEMES.get(sub, sub), rest or "default", DatasetKind.DATABASE)

    # ---------------------------------------------------- connection strings
    def from_connection_string(self, value: str, system: str | None = None) -> Dataset | None:
        """ODBC / ADO.NET / PDO / libpq keyword / Go MySQL DSN connection strings."""
        pdo = _PDO_RE.match(value)
        if pdo and "=" in pdo.group("rest"):
            driver = pdo.group("driver").lower()
            mapped = {"pgsql": "postgres", "sqlsrv": "sqlserver", "oci": "oracle", "dblib": "sqlserver"}
            return self._kv_database(mapped.get(driver, driver), pdo.group("rest"))
        go_dsn = _GO_MYSQL_DSN_RE.search(value)
        if go_dsn:
            name = go_dsn.group("host") + (f"/{go_dsn.group('db')}" if go_dsn.group("db") else "")
            return Dataset(system or "mysql", name or "default", DatasetKind.DATABASE)
        if "=" not in value:
            return None
        if ";" in value and _KV_CONN_RE.search(value):
            driver = (_kv_lookup(value, ("driver", "provider")) or "").lower()
            detected = next((s for key, s in _DB_SCHEMES.items() if key in driver), None)
            return self._kv_database(detected or system or "sqlserver", value)
        if _PG_KEYWORD_DSN_RE.search(value) and ";" not in value:
            pairs = dict(_iter_space_pairs(value))
            host = pairs.get("host", "")
            port = pairs.get("port")
            db = pairs.get("dbname") or pairs.get("database")
            name = host + (f":{port}" if port else "") + (f"/{db}" if db else "")
            return Dataset(system or "postgres", name or "default", DatasetKind.DATABASE)
        return None

    def _kv_database(self, system: str, params: str) -> Dataset:
        host = _kv_lookup(params, ("server", "data source", "host", "hostname", "address", "addr"))
        host = (host or "").removeprefix("tcp:").replace(",", ":")
        port = _kv_lookup(params, ("port",))
        db = _kv_lookup(params, ("database", "initial catalog", "dbname", "db"))
        name = host + (f":{port}" if port and ":" not in host else "") + (f"/{db}" if db else "")
        return Dataset(system, name or "default", DatasetKind.DATABASE)

    # ------------------------------------------------------------- by hint
    def _from_hint(self, value: str, hint: DatasetKind, system: str | None) -> Dataset | None:
        if hint is DatasetKind.UNKNOWN:
            hint = self.guess_kind(value)
        match hint:
            case DatasetKind.TABLE:
                return self.table(value, system)
            case DatasetKind.FILE:
                return self.file(value)
            case DatasetKind.DATABASE:
                return Dataset(system or "database", value, DatasetKind.DATABASE)
            case DatasetKind.STREAM | DatasetKind.QUEUE:
                return Dataset(system or hint.value, value, hint)
            case DatasetKind.OBJECT_STORE:
                return Dataset(system or "object_store", value.lstrip("/"), hint)
            case DatasetKind.API:
                return Dataset(system or "endpoint", templatize_url_path(value).lstrip("/"), hint)
            case DatasetKind.MARKET_DATA:
                return Dataset(system or "market_data", value, hint)
            case _:
                return Dataset(system or "unknown", value, DatasetKind.UNKNOWN)

    def table(self, value: str, system: str | None = None) -> Dataset | None:
        name = normalize_table_name(value)
        if not name or not is_table_identifier(name):
            return None
        namespace = system or self.sql_namespace
        return Dataset(namespace, engine_table(namespace, name), DatasetKind.TABLE)

    def file(self, value: str) -> Dataset | None:
        path = normalize_path(value)
        return Dataset(self.file_namespace, path, DatasetKind.FILE) if path else None

    def dynamic(self, expression: str, path: str, line: int, kind: DatasetKind) -> Dataset:
        """A dataset whose identifier is only known at runtime."""
        label = " ".join(expression.split())[:80] or "?"
        return Dataset("dynamic", f"{path}:{line}:{label}", kind)

    @staticmethod
    def guess_kind(value: str) -> DatasetKind:
        if "/" in value or "\\" in value or has_data_extension(value):
            return DatasetKind.FILE
        if is_table_identifier(value):
            return DatasetKind.TABLE
        return DatasetKind.UNKNOWN


def _split_identifier(value: str) -> list[str]:
    return [m.group(0).strip() for m in _IDENT_PART_RE.finditer(value)]


def _kv_lookup(params: str, keys: tuple[str, ...]) -> str | None:
    for chunk in params.split(";"):
        key, sep, val = chunk.partition("=")
        if sep and key.strip().lower() in keys:
            return val.strip().strip("{}'\"") or None
    return None


def _iter_space_pairs(value: str) -> Iterator[tuple[str, str]]:
    for token in value.split():
        key, sep, val = token.partition("=")
        if sep:
            yield key.lower(), val.strip("'\"")
