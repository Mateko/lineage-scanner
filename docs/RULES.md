# Writing detection rules

Rules teach the scanner about libraries and in-house helpers. They are plain data and work for every
language because they match the normalised **callee** of a call site.

## Callee normalisation

| Source | Callee |
|---|---|
| Python `import pandas as pd; pd.read_csv(...)` | `pandas.read_csv` (imports resolved) |
| Python `s3 = boto3.client("s3"); s3.get_object(...)` | `boto3.client().get_object` (instances tracked) |
| Java `new SqlCommand(...)` | `SqlCommand` |
| C# `conn.Query<Trade>(...)` | `conn.Query` |
| Rust `sqlx::query!(...)` | `sqlx.query` |
| PHP `$pdo->query(...)` | `$pdo.query` |
| Fluent chains `spark.read.format("csv").load(p)` | `spark.read.format().load` |
| Java annotations `@Table(name = "x")` | `@Table` |
| Go composite literal `&s3.GetObjectInput{...}` | `s3.GetObjectInput` |

Patterns are case-insensitive globs (`fnmatch`): `*.read_parquet`, `boto3.client().get_object`, `@Query`.

## Call rules

```yaml
rules:
  - id: acme.load_prices            # unique, shown in reports and usable in disabled_rules
    patterns: ["acme.feeds.load_prices", "*.load_prices"]
    kind: market_data               # table | file | object_store | api | stream | queue | database | market_data | unknown
    mode: read                      # read | write | read_write | reference | file_mode | http_method | sql
    target: "{symbol|0}"            # template, see below
    filter: any                     # any | url | url_or_path | uri | path | sql | sql_or_table | table | route | data_file
    namespace: acme-feed            # fixed namespace (vendor feeds)
    system: null                    # namespace hint for tables/streams/databases (e.g. postgres, kafka, mongodb)
    mode_arg: null                  # template used by file_mode / http_method
    default_value: null             # dataset name when no argument resolves (e.g. "orders")
    languages: []                   # restrict to languages (empty = all)
    priority: 100                   # 100 specific, 50 normal, 10 generic
    confidence: 0.9
    role: null                      # free text, e.g. provides / execution
```

### Target templates

Literal text plus `{spec}` placeholders; a spec is a `|`-separated list of alternatives tried in order:

| Alternative | Meaning |
|---|---|
| `0`, `1`, ... | positional argument |
| `name` | keyword argument (also object keys `{topic: "x"}` and named args `name = "x"`) |
| `^0` | positional argument of the receiver call (`Path("x").read_text()` -> `{^0}`) |
| `*` | first argument whose value passes the rule's filter |

Examples: `"{filepath_or_buffer|0}"`, `"s3://{Bucket|0}/{Key|1}"`, `"{library}.{table}"`, `"{*}"`.

List literals expand into one dataset per element (`subscribe(["a", "b"])`). Unresolvable placeholders stay
visible as `{expr}`; if nothing resolves, specific rules report a `dynamic://file:line:expr` dataset.

### Modes

* `file_mode` - `open()`-style flags from `mode_arg` (`r` -> read, `w/a/x` -> write, `+` -> read_write).
* `http_method` - from `mode_arg` (e.g. `{method}`) or the callee name (`get` -> read, `post/put/patch/delete` -> write).
* `sql` - the value is analysed as SQL; sources become reads, targets writes (DDL -> reference), with
  column lineage. Bare identifiers become table reads.

## Declaration rules

Match assignments such as ORM table names or SQL constants (`targets` are globs over the last name segment):

```yaml
assignment_rules:
  - id: acme.table_constant
    targets: ["*_TABLE"]
    kind: table
    mode: reference                 # or sql to analyse the value as SQL
```

## Shipping rules in a package

```python
# acme_lineage/__init__.py
from lineage_scanner.analysis.code.rules import CallRule, ModeStrategy
from lineage_scanner.domain import DatasetKind

def rules():
    return [
        CallRule("acme.lake", ("*.write_to_lake",), DatasetKind.OBJECT_STORE, ModeStrategy.WRITE,
                 target="s3://acme-lake/{table|0}"),
    ]
```

```toml
[project.entry-points."lineage_scanner.rules"]
acme = "acme_lineage:rules"
```

Check what is loaded with `lineage-scan rules --search acme`.
