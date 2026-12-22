# lineage-scanner

[![CI](https://github.com/Mateko/lineage-scanner/actions/workflows/ci.yml/badge.svg)](https://github.com/Mateko/lineage-scanner/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/lineage-scanner)](https://pypi.org/project/lineage-scanner/)
[![Python](https://img.shields.io/pypi/pyversions/lineage-scanner)](https://pypi.org/project/lineage-scanner/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](https://github.com/Mateko/lineage-scanner/blob/main/LICENSE)

**Static data-source discovery and column-level data lineage for polyglot codebases.**
Developed by [Entitix](https://entitix.tech) - self-hosted data governance, column-level lineage and data modeling.
Every scan writes `lineage.ndjson`, [OpenLineage](https://openlineage.io) events any lineage tool reads. It [imports into Entitix](#use-the-results-in-entitix) as data models
(tables with their typed columns, API endpoints and topics with their attributes), processes and column-level data
lineage.

`lineage-scanner` reads a repository - Python, SQL/dbt, notebooks, JVM, JS/TS, Go, .NET, Rust, Ruby, PHP, R,
Julia, MATLAB, shell, YAML/JSON/TOML/XML configs, OpenAPI/AsyncAPI specs and Terraform - and answers two
questions without running anything:

1. **Where does data come from and go to?** An inventory of every database, table, file, bucket, API, topic,
   queue and market-data feed the code touches, with exact file:line evidence.
2. **How does it flow?** A lineage graph (`dataset -> dataset`) with schema-aware column-level lineage for SQL
   (direct *and* indirect: filters, joins, grouping, windows, conditions), cross-language joins on shared
   datasets, impact analysis and OpenLineage export.

```text
$ lineage-scan scan ./platform -f html -f openlineage
 lineage-scanner - platform (0.1s)
 Files scanned             21
 Data sources (datasets)   72
 Lineage flows             41
 Column mappings           38
 Known table schemas        5
```

Built with quant / trading platforms in mind: Bloomberg, Refinitiv/LSEG, yfinance, FRED, Nasdaq Data Link,
Polygon, Databento, CCXT, Alpaca, IBKR, QuantConnect, WRDS, kdb+, ArcticDB are first-class sources, and order
routing (`placeOrder`, `create_order`, FIX) is modelled as a data sink.

---

## Contents

- [Highlights](#highlights)
- [Install](#install)
- [Usage](#usage)
- [What is detected](#what-is-detected)
- [How it works](#how-it-works)
- [Outputs](#outputs)
- [Use the results in Entitix](#use-the-results-in-entitix)
- [Configuration](#configuration)
- [Extending](#extending)
- [Limitations](#limitations)
- [Development](#development)
- [License](#license)

## Highlights

- **Every language, one model.** Python is parsed with `ast`; other languages with tree-sitter (optional) or a
  dependency-free universal lexer. Both produce the same intermediate `CodeModel`, so ~300 declarative rules
  work everywhere.
- **Real SQL lineage.** [sqlglot](https://github.com/tobymao/sqlglot) parses 20+ dialects: sources, targets, CTEs,
  `MERGE`, `UPDATE`, `COPY`, `read_parquet()`, views, `SELECT INTO`. Column lineage follows the OpenLineage
  model: DIRECT (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`) and INDIRECT (`FILTER`, `JOIN`, `GROUP_BY`,
  `SORT`, `WINDOW`, `CONDITIONAL`). dbt `ref()`/`source()`/`config()` and Jinja are understood.
- **Schema-aware.** Table schemas are learned before scanning - DDL, views/CTAS and dbt models (resolved in
  dependency order), dbt `schema.yml`, `target/catalog.json`/`manifest.json`, seeds, SQLAlchemy, SQLModel and Django models, or files
  you pass with `--schema` - so `SELECT *` expands to real columns through whole chains of views and models.
- **Columns and API attributes.** Column types, nullability, primary keys and descriptions are kept from every
  schema source and completed across them (DDL types, dbt descriptions and `not_null` tests, warehouse comments);
  OpenAPI / Swagger endpoints and AsyncAPI channels get the fields of their request, response and message
  payloads (JSON Schema or Avro), typed as [Entitix](https://entitix.tech) harvests them.
- **Data-flow, not just grep.** Constant propagation (f-strings, `os.path.join`, `Path /`, `.format`,
  `os.getenv` defaults, concatenated Java strings), instance tracking (`s3 = boto3.client("s3")`), and taint
  analysis with inter-procedural function summaries connect `read -> transform -> write` across helper functions.
- **Across modules.** Python modules export symbolic summaries that are linked after extraction: data returned
  by `from quant.lake import load_prices`, written by a shared `save(df, path)` helper or read by
  `load(table)` running `f"select * from {table}"` is resolved at each call site, through re-exports, relative
  imports, instance methods and chains of callers.
- **Web applications, end to end.** The routes of FastAPI and Flask applications get the path they are served under
  (router and blueprint prefixes composed across modules), and what their handlers do through SQLAlchemy and SQLModel
  models - `db.query(User).filter(...)`, `User(name=...)`, `user.name = ...`, `select(User)`, `db.delete(user)`,
  `Item.model_validate(item_in)`, `item.sqlmodel_update(data)` - becomes
  reads, inserts, updates and deletes of the tables and columns the code names. A row a FastAPI dependency gives a
  handler (`user: User = Depends(get_current_user)`) is followed to the columns of it the endpoint returns. Django's ORM is read alike:
  `Check.objects.filter(project__owner=user)`, `get_object_or_404(...)`, `check.ping_set.create(...)`,
  `check.save(update_fields=[...])`, `order.tags.add(tag)`, with the tables their lookups join. Django's routes are read
  from its URLconfs, as Django resolves them from `ROOT_URLCONF`: function and class-based views, the generic views of
  Django and of Django REST framework, and the viewsets registered with its routers. What the framework does for them -
  `list`, `create`, `UpdateView` - reads or writes the view's model with the fields of its serializer or form, and so do
  `form.save()`, `serializer.save()` and `self.get_object()` in the code's own views. So a table is linked to the
  endpoints that return it, through service modules too, and an endpoint to the tables a request changes - field by
  field: the Pydantic models, serializers, forms and returned dictionaries of the handlers are the attributes of the
  API. Express applications (JavaScript, TypeScript) are read too: routers mounted across modules, handlers in
  controllers, and the tables a handler queries itself.
- **Infrastructure and orchestration.** Airflow, Dagster and Prefect workflows, AWS Step Functions and dag-factory
  YAML become jobs per task, ordered like the scheduler orders them. CloudFormation / SAM templates (intrinsics resolved), Kubernetes
  resources of the data operators (Strimzi, Kafka Connect, ACK, Crossplane, Config Connector, CloudNativePG) and
  Kafka Connect connectors (Debezium CDC, JDBC, S3/GCS, BigQuery, Snowflake, ...) become datasets and flows
  named exactly like the code's. Airflow tasks are jobs of their own (`<dag_id>.<task_id>`, with their DAG and
  upstream tasks), as the Airflow OpenLineage integration names them at runtime. Terraform is evaluated, not
  grepped: variables, `tfvars`, locals, references across files, `for_each` and `file()` resolve, and table
  definitions (Glue, BigQuery, Snowflake, Databricks) contribute schemas and view lineage.
- **Safe by default.** Credentials in URIs, connection strings, headers and tokens are never emitted: datasets
  keep only host/database, evidence snippets are redacted.
- **Standards-based output.** OpenLineage RunEvents with `schema` and `columnLineage` facets (send them to
  Marquez, DataHub, OpenMetadata, Atlan or Dataplex; the producer is
  `https://entitix.tech/lineage-scanner/<version>`; [Entitix](https://entitix.tech) makes data models, processes and
  column-level data flows of them), JSON, interactive HTML, Mermaid, Graphviz, CSV, Markdown.
- **Fast, and incremental.** Parallel extraction across processes (~900 files/2s on a laptop); with `--cache`,
  re-scans only extract files whose content - or whose consulted table schemas and imports - changed
  (about 8x faster warm scans).
- **Extensible.** Add a library with a few lines of YAML; ship extractors, rules or exporters as entry-point
  plugins.

## Install

Requires Python 3.12+.

```bash
uv tool install "lineage-scanner[treesitter]"   # or: pipx install "lineage-scanner[treesitter]"
uv tool install lineage-scanner                 # without the tree-sitter parsers (JVM, JS/TS, Go, .NET ...)
# or, inside a project
uv add "lineage-scanner[treesitter]"            # or: pip install "lineage-scanner[treesitter]"
```

The development version: `uv tool install "git+https://github.com/Mateko/lineage-scanner.git"`.

The `treesitter` extra adds exact parsers for Java, Kotlin, Scala, JS/TS, Go, C#, Rust, Ruby and PHP. Without it
the universal lexer is used - it is less precise but covers every language.

## Usage

```bash
# Scan and write reports (default: lineage.json, lineage.html, lineage.ndjson) into ./lineage-report
lineage-scan scan path/to/repo

# Pick formats, SQL dialect and confidence threshold
lineage-scan scan . -f html -f openlineage -f mermaid --dialect snowflake --min-confidence 0.6 -o out/

# Expand SELECT * with warehouse schemas (dbt artifacts, information_schema CSV, JSON/YAML, DDL)
lineage-scan scan . --schema dbt/target/catalog.json --schema exports/columns.csv

# Schemas read from the database by ddl-harvester: also names each table as the database does
lineage-scan scan . --schema ddl-report/ddl.ndjson

# Incremental: reuse results of unchanged files (per-user cache, or --cache-dir .cache/lineage in CI)
lineage-scan scan . --cache

# Quick inventory in the terminal (or --json for scripting)
lineage-scan inventory . --kind market_data

# Impact analysis on a saved report: what breaks if raw.trades changes?
lineage-scan impact lineage-report/lineage.json raw.trades
lineage-scan impact lineage-report/lineage.json fct_positions --upstream

# Push OpenLineage events to Marquez / DataHub / OpenMetadata
lineage-scan emit lineage-report/lineage.ndjson --url http://localhost:5000

# Introspection
lineage-scan areas .                                   # the areas Entitix makes data models of, to correct
lineage-scan rules --search kafka
lineage-scan languages
lineage-scan formats
```

### Python API

```python
from lineage_scanner import scan

result = scan("path/to/repo", sql_dialect="bigquery")
graph = result.graph

for dataset in graph.downstream("warehouse://raw.trades"):
    print(dataset.id, dataset.kind)

for flow in graph.flows_between("warehouse://raw.trades", "warehouse://mart.daily_pnl"):
    for column in flow.columns:
        print(column.target_column, "<-", column.source_column, column.transformation)
```

## What is detected

| Area | Examples |
|---|---|
| SQL & dbt | `.sql/.hql/...` files, dbt models (`ref`, `source`, `config`), embedded SQL in any language, Jupyter `%%sql` |
| Dataframes | pandas, polars, pyarrow, dask, modin, cudf, duckdb, numpy, xarray, h5py/netCDF, geopandas |
| Spark | DataFrameReader/Writer in Python/Scala/Java (`read.format().load`, `saveAsTable`, `insertInto`, JDBC, Delta, temp views, `spark.sql`) |
| Databases | SQLAlchemy, DB-API drivers, JDBC, Spring/JPA (`@Table`, `@Query`), Hibernate, MyBatis XML, EF Core, Dapper, ADO.NET, Go `database/sql`/pgx/gorm, sqlx/diesel, ActiveRecord, PDO/mysqli, DBI (R), LibPQ (Julia), MongoDB, Redis, Elasticsearch, Cassandra, Neo4j, InfluxDB, kdb+, ArcticDB |
| Cloud storage | S3 (boto3, AWS SDK v3 / Go), GCS, Azure Blob, fsspec/s3fs/smart_open, `s3://`/`gs://`/`abfss://` literals, BigQuery load jobs |
| APIs | requests, httpx, aiohttp, urllib, fetch, axios, got, Spring RestTemplate/WebClient, OkHttp, HttpClient (.NET), Go net/http, reqwest, Faraday, Guzzle, httr, gRPC, WebSockets, GraphQL, OpenAPI / Swagger specs (with the fields of request and response bodies); exposed endpoints are marked: the routes of FastAPI, Flask and Django (URLconfs, Django REST framework routers) `role=server`, with their full path, those of Express and Spring `role=provides` |
| Streaming | Kafka (kafka-python, confluent, aiokafka, KafkaJS, Spring `@KafkaListener`, segmentio, sarama, rdkafka), RabbitMQ/AMQP, SQS, SNS, Kinesis, Pub/Sub, Service Bus, AsyncAPI 2 / 3 specs (with the fields of message payloads, JSON Schema or Avro) |
| Market data / trading | Bloomberg (blpapi, xbbg, Rblpapi), Refinitiv/LSEG, yfinance, FRED, Nasdaq Data Link, pandas-datareader, Alpha Vantage, Tiingo, Polygon, Databento, OpenBB, quantmod, QuantConnect, backtrader, zipline, WRDS, CCXT, Alpaca, IBKR, QuickFIX |
| Files | `open()`, pathlib, Java IO/NIO, Kotlin `File().readText`, Node `fs`, .NET `File.*`, Go `os`, Rust `std::fs`, R/Julia/MATLAB readers and writers |
| Config | URIs / JDBC / ODBC / libpq / PDO / Go DSNs / AWS ARNs anywhere in YAML, JSON, TOML, INI, `.properties`, `.env`, XML; `host`+`database` groups; `table:`, `topic:`, `bucket:`, `queue:` keys; docker-compose services; dbt `sources`/`models` YAML; CI `run:` steps |
| Infrastructure | Terraform (HCL evaluated per module: variables, `tfvars`, locals, cross-file references, `for_each` / `count`, `file()` / `templatefile()`; local module calls instantiated with their arguments, `optional()` defaults and outputs): S3, RDS/Aurora, Redshift, DynamoDB, Kinesis, MSK, SQS, SNS, Glue, Athena, BigQuery, GCS, Pub/Sub, Cloud SQL, Azure storage/SQL/Event Hubs, Snowflake, Databricks, Confluent; view SQL and table schemas (Glue, BigQuery, Snowflake, Databricks, S3 Tables), external tables, BigQuery jobs and scheduled queries, Athena named queries, Snowflake tasks / pipes, Redshift Data statements. CloudFormation / SAM (YAML or JSON): ~25 data stores, Firehose delivery streams, event source mappings, SNS subscriptions, S3 notifications, EventBridge rules and Pipes, Glue tables (columns, Athena views) and crawlers, S3 Tables, Athena named queries, Lambda environment variables, SAM events and policies, IAM grants. AWS DMS endpoints and replication tasks / configs (CloudFormation and Terraform): selection and transformation rules, S3 / Kinesis / Kafka / DynamoDB / Redshift / OpenSearch / DocumentDB targets |
| Kubernetes | Strimzi `KafkaTopic` / `KafkaConnector`; AWS Controllers for Kubernetes, Crossplane (AWS, GCP, Azure) and Config Connector resources: buckets, tables, queues, topics, streams, databases, Pub/Sub subscriptions with BigQuery / Cloud Storage / push delivery, BigQuery tables (schema, views, external data) and jobs (SQL, load, extract, copy), Glue `CatalogTable`s, Lambda event source mappings, EventBridge Pipes, SNS subscriptions; CloudNativePG and Zalando Postgres clusters |
| Kafka Connect | REST JSON, `.properties` and Strimzi connectors. Sources: Debezium (PostgreSQL, MySQL, SQL Server, Oracle, Db2, MongoDB, ...), JDBC (table / query mode), MongoDB, MirrorMaker 2, FileStream. Sinks: JDBC / Debezium JDBC, S3, GCS, BigQuery, Snowflake, Elasticsearch / OpenSearch, MongoDB, HTTP, FileStream. Topic routing (`RegexRouter`, `ByLogicalTableRouter`) is applied |
| Orchestration | Airflow: operators, `@task` functions and `python_callable`s become task jobs `<dag_id>.<task_id>` with parent DAG and upstream tasks (`>>`, `<<`, `chain`, `cross_downstream`, `set_upstream`, TaskFlow arguments, `TaskGroup`); `inlets` / `outlets` assets, asset `schedule`s, `@asset` (Airflow 3); SQL / transfer / HTTP operators; DAG factories (loops and factory functions are unrolled) and [dag-factory](https://github.com/astronomer/dag-factory) YAML. Dagster: `@asset` / `@multi_asset` (keys, groups, upstream via parameters, `ins` and `deps`) named where their IO managers store them - S3 / GCS / ADLS2 pickles, filesystem, Polars, Snowflake, BigQuery, DuckDB, Delta Lake, Iceberg and project `UPathIOManager` subclasses bound in `Definitions` / `with_resources` - else `dagster://<key>`; op `@job` / `@graph`. Prefect: `@flow` / `@task` (ordering from passed results and `wait_for`). AWS Step Functions (`*.asl.json` / `.asl.yaml`, CloudFormation, SAM `DefinitionUri` + `DefinitionSubstitutions`, Terraform): task states become jobs `<state machine>.<state>` with upstream states; Athena / Redshift Data SQL, S3, DynamoDB, SQS, SNS, EventBridge, Kinesis, Firehose and HTTP integrations, Distributed Map `ItemReader` / `ResultWriter` |
| Shell | `aws s3 cp/sync`, `gsutil`, `azcopy`, `rclone`, `hdfs dfs`, `curl`/`wget`, `psql -c`, `mysql -e`, `bq query/load/extract`, `snowsql`, `beeline`, `kafka-console-*` |

Anything else is still caught by low-priority heuristics: any call receiving SQL text, an absolute URL or a
data-file path / object-store URI, plus free-standing literals (connection strings, URIs, SQL, data paths).

## How it works

```mermaid
flowchart LR
  subgraph Discovery
    A[FileDiscovery<br/>.gitignore aware] --> B[Language detection]
  end
  subgraph Extraction["Extraction (parallel, per file)"]
    B --> R{ExtractorRegistry<br/>chain of responsibility}
    R --> C[CodeExtractor]
    R --> S[SqlFileExtractor<br/>dbt]
    R --> N[NotebookExtractor]
    R --> K[ConfigFileExtractor]
    R --> O[ApiSpecExtractor]
    R --> T[TerraformExtractor]
    R --> H[ShellExtractor]
    K --> I["Document interpreters<br/>CloudFormation | Kubernetes | Kafka Connect | compose | dbt"]
    C --> F["Frontends<br/>python-ast | tree-sitter | lexical"]
    F --> M[(CodeModel)]
    M --> E[RuleEngine<br/>~300 declarative rules]
    M --> L[LiteralClassifier]
    M --> D[DataflowAnalyzer<br/>taint + summaries]
    E --> Q[SqlAnalyzer<br/>sqlglot]
    S --> Q
  end
  D -- ModuleLinkage --> XL[CrossModuleLinker<br/>call-graph SCCs]
  subgraph Domain
    E & L & D & Q & I & O & T & H & XL --> G[LineageGraphBuilder]
    G --> LG[(LineageGraph)]
  end
  LG --> X[Exporters<br/>JSON - OpenLineage - HTML - Mermaid - DOT - CSV - MD]
```

Before extraction, a **schema pre-pass** builds a catalog of table schemas (see
[Schema-aware column lineage](#schema-aware-column-lineage)) and a **module index** maps the repository's Python
modules; every worker process uses both. After extraction, the **cross-module linker** resolves what single
files could not know (see [Cross-module data-flow](#cross-module-data-flow)).

See [docs/ARCHITECTURE.md](https://github.com/Mateko/lineage-scanner/blob/main/docs/ARCHITECTURE.md) for the design (hexagonal core, patterns, algorithms) and
[docs/RESEARCH.md](https://github.com/Mateko/lineage-scanner/blob/main/docs/RESEARCH.md) for the research and design decisions behind it.

### Schema-aware column lineage

Column lineage is only as good as what is known about the tables involved. The scanner collects schemas from,
in order of trust (a more trusted source replaces a less trusted one for the same table):

| Source | Trust | Notes |
|---|---|---|
| dbt `target/catalog.json` | warehouse | found next to every `dbt_project.yml`, although `target/` is not scanned |
| DDL column lists, `--schema` / `schema_files` | declared | JSON/YAML (`{table: [cols]}`, `{table: {col: type}}`, nested `{db: {table: ...}}`), `information_schema.columns` CSV, `.sql` dumps, dbt artifacts |
| tables declared as infrastructure | declared | Glue storage descriptors and partition keys, Athena view metadata, BigQuery JSON schemas (inline, `jsonencode`, `file()`), Iceberg schemas of S3 Tables, Snowflake / Databricks column blocks - in Terraform, CloudFormation, Config Connector and Crossplane |
| views, CTAS, dbt models, infrastructure views | inferred | output columns derived in dependency order, so `*` expands through chains |
| dbt properties YAML, `manifest.json` | documented | often partial; used when nothing better is known |

Names are matched exactly, then by a unique suffix (`trades` finds `raw.trades`); ambiguous names resolve to
nothing rather than to a guess. A query that qualifies a column with a table's alias (`f.code`) proves the
column exists, so partial schemas are completed on the fly.

```sql
INSERT INTO mart.pos
WITH f AS (SELECT sym, CASE WHEN side = 'B' THEN qty ELSE -qty END AS sq, ts FROM trades WHERE status = 'FILLED')
SELECT sym, SUM(sq) AS pos, LAG(sq) OVER (PARTITION BY sym ORDER BY ts) AS prev FROM f GROUP BY sym, sq, ts
```

| Output column | Source column | Type | Subtype |
|---|---|---|---|
| `pos` | `trades.qty` | DIRECT | AGGREGATION |
| `pos` | `trades.side` | INDIRECT | CONDITIONAL |
| `prev` | `trades.sym`, `trades.ts` | INDIRECT | WINDOW |
| *(whole dataset)* | `trades.status` | INDIRECT | FILTER |
| *(whole dataset)* | `trades.sym`, `trades.qty`, `trades.side`, `trades.ts` | INDIRECT | GROUP_BY |

Dataset-wide dependencies are exported in the OpenLineage facet's `dataset` list (as the spec recommends) and
with `"target": null` in `lineage.json`. `MERGE` and `UPDATE` get column lineage too: each `WHEN` branch /
`SET` list is analysed as a query, the merge condition yields `JOIN` and `WHEN ... AND` conditions `FILTER`.

### Columns and API attributes

Besides the column names lineage needs, every schema source keeps what it says about a column: its type, whether it
may be null, whether it belongs to the primary key and its description. The most trusted source's details come
first and the others fill in what it leaves unsaid, so a DDL file's types and `NOT NULL` and a dbt `schema.yml`'s
descriptions end up on the same column.

| Source | Type | Not null | Primary key | Description |
|---|---|---|---|---|
| DDL (`CREATE TABLE`) | column type, as the dialect writes it | `NOT NULL` | `PRIMARY KEY` (column or table constraint) | `COMMENT` |
| dbt `catalog.json` | warehouse type | | | warehouse comment |
| dbt properties YAML, `manifest.json` | `data_type` | `not_null` constraint or test | `primary_key` constraint | `description` |
| `--schema` mapping files, `information_schema.columns` CSV | `{col: type}`, `type` / `data_type` | `nullable: false`, `is_nullable = NO` | | `column_comment` |
| Glue, Athena views, S3 Tables | `Type` | `Required` (S3 Tables) | | `Comment` |
| BigQuery | `type` (`REPEATED` is `ARRAY<type>`) | `mode: REQUIRED` | | `description` |
| Snowflake, Databricks (Terraform) | `type` | `nullable = false` | | `comment` |
| SQLAlchemy models, `Table(...)` | as the database names it (`VARCHAR(255)`, `TIMESTAMP`), from `Mapped[...]` for a bare `mapped_column()` | `nullable=False`, a primary key, `Mapped[X]` without `Optional` | `primary_key=True` | `comment`, `doc`, the foreign key |
| SQLModel classes with `table=True` | as SQLModel creates it from the annotation (`str` with `max_length=32` is `VARCHAR(32)`), `sa_type`, `sa_column` | the annotation without `Optional` or `\| None`, `nullable=False`, a primary key | `primary_key=True` | `description`, the `comment` of `sa_column_kwargs`, `foreign_key` |
| Django models | as Django creates it on PostgreSQL (`CharField(max_length=20)` is `VARCHAR(20)`, `JSONField` `JSONB`), a foreign key as the type of the key it refers to | `null=True` | `primary_key=True`, else the `id` Django adds (`DEFAULT_AUTO_FIELD`) | `db_comment`, `help_text`, the foreign key |

SQLAlchemy models are read without importing them: a class with a `__tablename__` (declarative, `mapped_column`
with `Mapped[...]` annotations, Flask-SQLAlchemy's `db.Column`), with the columns of the mixins it inherits from,
in other modules too, and `Table("name", metadata, Column(...))`, with `schema` from `__table_args__` or the call.
A SQLModel class with `table=True` is a table named after the class in lower case (`TeamMember` is `teammember`)
unless it has a `__tablename__`; its columns are its annotated fields and those of the models it inherits from
(`UserBase`), with what `Field(...)` says of them; a `Relationship` and a `ClassVar` are no columns.
A Django model is a table named `<app label>_<model>` (`api_check`, the label of the app's `AppConfig` if it has one)
unless its `Meta.db_table` says otherwise, with the columns Django creates: the `id` it adds, the fields of the
abstract models it derives from, a foreign key as `<name>_id` (`db_column`), a many-to-many field as a table of its
own (`api_check_tags`), the child of a concrete model as a table that refers to its parent's row (`order_ptr_id`); a
proxy is its parent's table. The models of `django.contrib` a project uses (`auth_user`, `auth_group`,
`django_session`, ...) are tables of the settings that install them, `AUTH_USER_MODEL` replaces `auth_user`, and
migrations are not read: the models say what they create.

API endpoints and channels get the fields of their payloads: OpenAPI 3 request bodies and successful responses (the
JSON content first), Swagger 2 body parameters and response schemas, AsyncAPI 2 and 3 message payloads in JSON
Schema or Avro. The fields are the top-level properties (of the items, for an array), with `allOf` merged, `oneOf`
/ `anyOf` united and local `$ref`s followed. An endpoint lists what `GET` returns, then what its other operations
are sent and return. Types are written as Entitix's own harvest of OpenAPI and Avro documents writes them
(`timestamp` for a `date-time` string, `bigint` for `int64`, `varchar(32)` for `maxLength: 32`, the schema's name
for a `$ref`), so an endpoint found in a repository and the same endpoint harvested in Entitix describe their
attributes alike. A field is nullable unless the schema requires it.

```yaml
paths:
  /positions/{account}:
    get:
      responses:
        "200":
          content:
            application/json:
              schema: {type: array, items: {$ref: "#/components/schemas/Position"}}
components:
  schemas:
    Position:
      required: [account, quantity]
      properties:
        account: {type: string, maxLength: 32}      # varchar(32), not null
        quantity: {type: integer, format: int64}    # bigint, not null
        cost_basis: {type: number, nullable: true}  # decimal, nullable
```

The fields are written to `lineage.json` (`schemas`), to the OpenLineage `schema` facet of inputs and outputs
(`type`, `description`) and to the Entitix import file (typed columns of tables, attributes of `REST_API` and
`KAFKA_TOPIC` entities).

### Cross-module data-flow

Each Python file is still analysed on its own (in parallel), but what it cannot know stays *symbolic* in a
per-module summary: "the value returned by `quant.lake.load` at this call", "whatever the caller passes as
`path`", "the table named by `{table}` in `select * from {table}`". After extraction the linker resolves the
summaries over the project call graph, callees first (strongly connected components; a bounded worklist
fixpoint for recursion), and instantiates them at every call site:

```python
# src/quant/lake.py                                  # jobs/daily.py
def load(table):                                     from quant import save        # re-exported in __init__
    return pd.read_sql(f"select * from {table}", E)  from quant.features import momentum

def save(df, path):                                  def refresh(name):
    df.to_parquet(path)                                  save(momentum(name), "out/" + name + ".parquet")

# src/quant/features.py                              refresh("prices_eod")
from .lake import load
def momentum(table):
    return load(table).pct_change()
```

yields `warehouse://prices_eod -> file://out/prices_eod.parquet`, attributed to `jobs/daily.py` (the call that
names both datasets), plus the read and write accesses there (`"via": "src.quant.lake.load"`). Imports are
resolved against the repository's own modules: exactly, then by a unique suffix (`quant.lake` finds
`src/quant/lake.py`), then by proximity to the importer; ambiguous imports resolve to nothing. When a call site
passes a value that is unknown statically, the templated dataset (`warehouse://{table}`) is used instead.
Calls inside one file are linked the same way: `run("2024-01-02")` turns `f"{DATA_DIR}/prices/{day}.parquet"`
in `run` into `data/prices/2024-01-02.parquet`. Flows found this way use the detector `dataflow.linked`.
Disable with `--no-cross-module` / `cross_module: false`.

### Infrastructure manifests and Airflow tasks

Configuration documents go through **document interpreters** first: the first interpreter that recognises a
document (a CloudFormation template, a Kubernetes resource of a known operator, a Kafka Connect connector, a
compose file, dbt properties) reports what it understands and hands the rest back to the generic key/value
analysis, so nothing is lost when a resource type is unknown.

Names are shared with the rest of the scanner: an ARN, an SQS queue URL, a Crossplane `Bucket`, a Config
Connector `BigQueryTable` and a Terraform `aws_s3_bucket` all name the same dataset (`s3://quant-lake`,
`sqs://orders`, `bigquery://market.ticks`), and the relational tables a Debezium or JDBC connector moves land in
the same namespace as SQL, so a CDC pipeline joins the lineage of the queries that use its tables:

```yaml
# Strimzi KafkaConnector                         ->  warehouse://oms.fills -> kafka://cdc.oms.fills
class: io.debezium.connector.postgresql.PostgresConnector
config: {topic.prefix: cdc, table.include.list: oms.fills}
```

Every CloudFormation resource, connector and Kubernetes object is a *unit*: flows are only inferred between
reads and writes of the same unit, so a template defining forty resources does not pair every input with every
output.

Step Functions state machines are orchestration too: each `Task` state (and a Distributed `Map` that reads or
writes S3) is a job `<state machine>.<state>` whose upstream jobs are the nearest task states before it, through
`Choice`, `Parallel` and `Map`. The data a state touches follows from its service integration - an Athena or
Redshift Data query, an S3 copy, a DynamoDB write, an SQS message - and from its `Parameters` / `Arguments`;
values computed at run time (`"Key.$"`, JSONata `{% %}`) are not datasets. A SAM template's `DefinitionUri`
file is read with the template's `DefinitionSubstitutions` applied. DMS replication tasks move the tables their
selection rules list to where the target endpoint writes them (`s3://lake/<folder>/<schema>/<table>`, a Kinesis
stream, a Kafka topic), after the transformation rules rename them:

```yaml
OmsToLake:                    # warehouse://oms.fills -> s3://quant-lake/dms/oms/fills
  Type: AWS::DMS::ReplicationTask
  Properties: {SourceEndpointArn: !Ref OmsSource, TargetEndpointArn: !Ref LakeTarget, TableMappings: ...}
```

Dagster and Prefect are handled the same way. A Dagster asset is a task of its group (`<group>.<asset key>`)
that writes its asset and reads its upstream assets, so asset dependencies are lineage; ops of a `@job` / `@graph`
and tasks of a Prefect `@flow` are ordered by the results passed between them. Code in an asset, op or task
function belongs to that job.

An asset is named where Dagster stores it. The value an asset returns goes to the IO manager its
`io_manager_key` names among the resources of its code location, so the scanner evaluates the `resources` of every
`Definitions(...)` / `with_resources(...)` - module constants and dictionaries imported from other modules included
- and names the asset the way the IO manager does: `<base>/<key>` for S3, GCS, ADLS2, filesystem and Polars
managers, the table `key[-1]` in the schema `metadata["schema"]`, else the manager's `schema`, else `key[-2]` for
Snowflake, BigQuery, DuckDB, Delta Lake and Iceberg. Downstream assets read the same dataset, through parameters or
`deps`, and other code reading the same object or table meets them in the graph:

```python
@asset(key_prefix="curated")                               # writes s3://quant-lake/dagster/curated/daily_prices
def daily_prices() -> pd.DataFrame: ...

@asset(io_manager_key="warehouse", metadata={"schema": "signals"})
def momentum(daily_prices: pd.DataFrame) -> pd.DataFrame: ...  # writes snowflake://analytics.signals.momentum

defs = Definitions(assets=[daily_prices, momentum], resources={
    "io_manager": S3PickleIOManager(s3_resource=S3Resource(), s3_bucket="quant-lake"),
    "warehouse": SnowflakePandasIOManager(database="ANALYTICS", account=EnvVar("SNOWFLAKE_ACCOUNT")),
})
```

A code location covers the directory of the file binding the resources and the project modules it imports; for
each resource key the nearest binding wins, and test files bind nothing. Resources selected by the environment
(`RESOURCES[os.getenv("DAGSTER_DEPLOYMENT", "local")]`) give every deployment: the accesses carry `deployment`
(`prod`, `local`) and a task's inputs flow only into outputs of the same deployment. Accesses also carry
`asset_key`, `io_manager` and `io_manager_key`. Assets that return nothing (`-> None`, `MaterializeResult`)
never reach an IO manager and stay `dagster://<key>`, as do assets without a configured IO manager - the implicit
default depends on the deployment.

In Airflow DAG files, each finding is attributed to the task whose code produced it - the operator call, its
`python_callable` or the `@task` body - and becomes part of the job `<dag_id>.<task_id>` (task groups prefix
the task id, as Airflow does). Task jobs record their DAG and upstream tasks; the OpenLineage export emits them
as `parent` and `jobDependencies` run facets, so the static lineage lines up with the events the Airflow
OpenLineage provider emits at runtime. `inlets` / `outlets` are the task's declared inputs and outputs, an
asset `schedule` an input of the DAG.

### Tables and views declared as infrastructure

Terraform is parsed with a tolerant HCL parser and evaluated per module - all `.tf` files of a directory, with
variable defaults overridden by `terraform.tfvars` / `*.auto.tfvars`, locals, references to other resources,
`for_each` / `count` instances, `dynamic` blocks and about sixty built-in functions, `file()`, `fileset()` and
`templatefile()` included. What stays unknown is kept visible as a placeholder (`{var.project}`). Table
resources then feed both halves of the scanner:

```hcl
resource "google_bigquery_table" "raw" {            # schema -> catalog: mart_prod.trades (trade_id, px, qty)
  for_each   = { for f in fileset(path.module, "schemas/*.json") : trimsuffix(basename(f), ".json") => f }
  dataset_id = google_bigquery_dataset.mart.dataset_id      # "mart_${var.env}", env = "prod" in tfvars
  table_id   = each.key
  schema     = file("${path.module}/${each.value}")
}
resource "google_bigquery_table" "enriched" {       # view -> bigquery://mart_prod.trades -> ...trades_enriched
  dataset_id = google_bigquery_dataset.mart.dataset_id      #   columns: trade_id, px, qty, notional <- px, qty
  table_id   = "trades_enriched"
  view {
    query          = "SELECT *, px * qty AS notional FROM `${var.project}.mart_prod.trades`"
    use_legacy_sql = false
  }
}
```

The same holds for Glue tables and Athena views (whose SQL and columns Athena stores base64-encoded), S3
Tables, Snowflake tables, views and dynamic tables, Databricks tables and views, in Terraform, CloudFormation
and the Kubernetes operators. Views become lineage into the view with column mappings, external locations
(Glue / Databricks storage, BigQuery external data) flows into the table. BigQuery jobs and scheduled queries,
Athena named queries, Snowflake tasks and pipes and Redshift Data statements contribute their SQL; SQL whose
engine is known is parsed in its dialect first. BigQuery tables are `dataset.table` everywhere - code that
queries `` `my-project.mart_prod.trades_enriched` `` through a BigQuery client meets the Terraform view.

Module calls are instantiated as Terraform does it. A directory another module calls with a local source is a
child module, evaluated once per call - per `for_each` / `count` instance of it - with the call's arguments
converted to the variable types (`optional()` attributes get their defaults); `module.<name>.<output>`
evaluates the child's output in that instance. A reusable module therefore names what each environment
deploys rather than a template:

```hcl
# envs/prod/main.tf                                   # modules/lake/main.tf
module "lake" {                                       # resource "aws_s3_bucket" "raw" {
  source = "../../modules/lake"                       #   bucket = "raw-${var.env}"   -> s3://raw-prod
  env    = "prod"                                     # }                               (and s3://raw-dev
}                                                     #                                  from envs/dev)
```

Findings in a child module carry the module address (`terraform_address`:
`module.lake.aws_s3_bucket.raw`) and the root module that called it (`terraform_root_module`: `envs/prod`).
A module nobody calls - a reusable module scanned on its own - is evaluated with its defaults, so its names
keep their placeholders (`s3://raw-{var.env}`).

### Incremental scans

With `--cache` (or `cache: true`) every file's result is stored in a SQLite database - by default in the
per-user cache directory, one database per repository; `--cache-dir` picks another place, e.g. one a CI job
restores. A stored result is reused when

1. the file's content, path and language are unchanged, and so is the *scan context*: the scanner's own code,
   the sqlglot / tree-sitter / plugin versions, every setting that influences extraction and the content of
   rule files; and
2. its **dependency trace** still verifies: while a file is extracted, every table schema it looks up and
   every import it resolves is recorded together with the answer. A file is extracted again only if one of
   those answers changed - adding a column to `raw.trades` re-extracts the DDL and the statements that read
   `raw.trades`, not the whole repository.

The schema catalog is cached as a whole (four most recent versions) under a digest of the files the schema
providers read, including dbt artifacts and seeds outside the scan, so code-only edits skip the schema
pre-pass. The Dagster index is cached the same way, under a digest of the Python files,
and the models and routes of applications under one of the Python, JavaScript and TypeScript files. Cross-module linking always runs on all results, which is why editing a shared helper re-extracts
that one file and still updates every caller's lineage.

| Repository | No cache | Cold cache | Warm | One file edited |
|---|---:|---:|---:|---:|
| 600 dbt models + 150 Python jobs | 1.07 s | 1.30 s | 0.14 s | 0.20 s (a Python job) / 0.94 s (a DDL table: 31 files + schema pre-pass) |
| mypy package (189 files) | 0.98 s | 1.27 s | 0.12 s | 0.35 s (`build.py`, 5.5k lines) |

Best of three runs on a laptop; the cold run pays for hashing, encoding and writing the database.

Entries are stored as tagged JSON through a whitelisting codec (never `pickle`), so a tampered or corrupt cache
costs a re-scan, not code execution; any database error falls back to scanning without the cache. Delete the
directory to start over.

### Confidence

Every access and flow carries a confidence score so consumers can choose precision vs. recall:

| Score | Meaning |
|---|---|
| 0.9 | Specific rule with a statically resolved identifier, parsed SQL, IaC declaration |
| 0.6 | Templated identifier (`f"s3://lake/{day}.parquet"`), regex-fallback SQL, generic heuristics, config literals, anything resolved across modules |
| 0.35 | Free-standing data paths, co-occurrence inference (a write whose inputs could not be traced), dynamic sources (`pd.read_csv(path)` where `path` is only known at runtime) |

## Outputs

| Format | File | Use |
|---|---|---|
| `json` | `lineage.json` | Full graph (datasets, jobs, accesses with evidence, flows with column lineage, the declared columns and API attributes of datasets, diagnostics); input for `impact` |
| `openlineage` | `lineage.ndjson` | One OpenLineage `RunEvent` per job, deterministic `runId`, `schema` facets with field types and descriptions, `columnLineage` facets (DIRECT/INDIRECT, dataset-level `dataset` list); Airflow tasks carry `parent` + `jobDependencies` run facets and `DAG` / `TASK` job types. Custom facets ([spec/facets](https://github.com/Mateko/lineage-scanner/tree/main/spec/facets)) add keys and nullability, and where in the code each use of data is; tools that do not know them ignore them |
| `html` | `lineage.html` | Interactive report: lineage graph, click-to-see upstream/downstream impact, searchable inventory |
| `mermaid` | `lineage.mmd` | Renders natively in GitHub/GitLab Markdown |
| `dot` | `lineage.dot` | `dot -Tsvg lineage.dot -o lineage.svg` |
| `csv` | `lineage.csv` | Data-source inventory for spreadsheets / governance tools |
| `markdown` | `lineage.md` | Summary for pull-request comments |
| `entitix` | `lineage.entitix.json` | **Deprecated**, goes in the next minor version: import `lineage.ndjson` into Entitix instead |

Dataset ids follow OpenLineage naming (`namespace` + `name`): `warehouse://mart.daily_pnl`,
`postgres://db:5432/research`, `s3://quant-lake/prices/{day}.parquet`, `https://api.vendor.com/v2/eod/{day}`,
`kafka://exec.reports.v1`, `bloomberg://SPX Index`, `dynamic://etl.py:42:path`.

An example generated from the bundled sample repository is in [docs/example-lineage.md](https://github.com/Mateko/lineage-scanner/blob/main/docs/example-lineage.md).

## Use the results in Entitix

lineage-scanner is developed by [Entitix](https://entitix.tech), self-hosted metadata management aligned with
DAMA-DMBOK: data models, the processes that move data between them and the business glossary in one graph, on your
own servers. It imports OpenLineage events: on an organization's *Import* page choose format *OpenLineage* and upload
`lineage.ndjson`, or send it with `emit`. It becomes:

- a data model per [area](#areas) of the code base (`Orders`, `Billing`), in a system named after the repository; a
  scan of a few datasets is one data model, named after the repository too;
- an entity per dataset, named as its system names it, the way Entitix's own data models are named: tables by their SQL name (`mart.daily_pnl`), files by their path, topics and
  queues by their name (`orders.accepted.v1`), market data by vendor and instrument (`yfinance · SPY`), objects by
  their URI (`s3://lake/prices/latest.parquet`). An API is an entity per resource: `/users`, `/users/{id}` and
  `/users/{id}/roles` are the `users API`, `/shops/{shopId}/orders/{id}` is of the `orders API`; the API of another
  system has its host in the name (`positions API · positions.quant.internal`). Where two systems have a dataset of one
  name, the system follows it (`orders · warehouse`). The full URI, or the paths of the endpoints, are in the entity's
  description;
- its attributes: the [columns and API attributes](#columns-and-api-attributes) a schema declares, in their order, with
  their types, nullability, primary keys and descriptions. Those of an API are the fields its endpoints return and are
  sent (`code varchar(20)`, `placed_at timestamp`), never its paths; where nothing declares them, the parameters of its
  calls. The other columns lineage names follow. Only a dataset that declares no column and is used as a whole gets
  the column `*`, of type `ALL`;
- a data store per database, bucket, broker or API host;
- processes that say what is done. Where the code serves an API, one per resource - `Manage orders · platform`, or `View
  orders` when requests change nothing -, with a step per request that exchanges data with the tables: `List orders`,
  `Create order`, `Delete order`. A workflow (Airflow DAG, Dagster or Prefect workflow, Step Functions state machine) is a
  process of its tasks, any other module that moves data a process of its functions (`Load prices · platform` of
  `etl/load_prices.py`, a task of a queue, a mutation of GraphQL, a Django management command) - but for what it lends:
  the services and repositories the handlers reach, and the functions another module calls, are part of what their
  callers do. The repository in the name keeps the processes of several repositories in one organization apart;
- what each step reads, creates, updates and deletes - by the HTTP method, the SQL statement or the ORM call -, column by
  column: `Create order` creates `orders.code` from `code` of the `orders API`. Only that: not the permissions a request
  checks or the log it keeps, nor the client that sends it. That is
  [column-level data lineage](https://entitix.tech/guides/data-lineage/) and
  [impact analysis](https://entitix.tech/guides/data-impact-analysis/) across code, SQL, dbt and infrastructure.

```bash
lineage-scan scan path/to/repo -o lineage-report       # writes lineage-report/lineage.ndjson
OPENLINEAGE_API_KEY=$TOKEN lineage-scan emit lineage-report/lineage.ndjson --batch \
  --url https://entitix.example/api/organizations/1/openlineage
```

`--batch` sends the whole scan in one request: Entitix finds the areas of a code base from all of it. The import needs a
version of Entitix that lists the format *OpenLineage*; for an older one write the deprecated format with `-f entitix`.

Entitix documents what the code base does with data, as sure as the scan is of it:

- the tests are left out (what `tests/`, `e2e/`, `test_*.py`, `*.spec.ts` and the like read and write is no data
  flow of the code base);
- a dataset is an entity when the code reads, writes or calls it, or a schema declares it (a model's table, a
  specified endpoint); a URL, a path or a connection string the code only mentions is in the reports, not in
  Entitix, and so is a dataset known only from a string that looks like a path;
- a name that is only a placeholder (`{table}`), the files of a web site (pages, scripts, styles, images, fonts)
  and the catalogs of a database (`information_schema`, `pg_catalog`) are no data;
- a database is the data source of its tables, not an entity.

Entitix keeps what it already holds, so importing a later scan adds only what is new. With the schema of the database
from [ddl-harvester](https://github.com/Mateko/ddl-harvester), in either order, both meet on the same tables, and the
types come from the database. A scan skips the reports of the last one: its output directory,
when it is inside the repository, and `lineage-report/` wherever it is. Entitix keeps
one target column for each column a step reads, so a step whose column feeds several targets becomes one step per
target (`<step> → <target>`), and no flow is lost.

### Areas

A data model of a whole application is a wall of boxes, so Entitix divides a code base of more than 20
entities into areas, 40 at most, a data model each. What belongs together is read from the code: the tables a process changes
and the API it serves, foreign keys (but not those to a table most others refer to), the module that declares the tables,
the folder the code is in (`orders/`, `marts/payments/`, but not layers such as `models/` or `staging/`) and the names
(`orders API`, `stg_orders`, `order_items`). An entity is in the data model of its own area and shown in those whose
processes use it too; what is linked to nothing is in the data model named after the repository.

This is a proposal. It is better the more the code says: a folder per domain divides well, while a code base with
everything in a few large folders leaves much in that last data model. And what the business calls an area and where it
ends is for people to say. So write the areas to a file, correct it and commit it - every scan follows it:

```bash
lineage-scan areas path/to/repo --dry-run              # only print the areas
lineage-scan areas path/to/repo                        # write .lineage-areas.yml, or add what it does not name yet
```

```yaml
# .lineage-areas.yml
areas:
  Sales:                  # renamed, merged, split: the names are yours
    - orders
    - orders API
    - invoice_*           # a pattern; an entity listed by its name goes first
  Staff: [users, users API]
systems:                  # optional: areas of another system than the repository
  Billing: [Sales]
```

An entity the file does not name joins the area most of its neighbours are in, or a newly proposed one. `lineage-scan areas`
adds such entities to the file and keeps the rest, except comments. Entitix matches data models by name and processes
within their data model, so correct the areas before the first import: an area renamed later is created, with its
processes, next to the old one, and a file exported before there were areas is best replaced in a new organization. Give
areas of several repositories in one organization names of their own unless they are to share a data model.

A scan reads code only. Like Entitix, which keeps metadata only, the reports hold names, locations and redacted
evidence and never data records, so an inventory of a whole code base can be kept current in Entitix without
access to production data.

## Configuration

CLI flags override the config file, which is `--config PATH` or the first of `.lineage-scanner.yml`,
`.lineage-scanner.yaml`, `.lineage-scanner.toml` or `[tool.lineage-scanner]` in `pyproject.toml`:

```yaml
# .lineage-scanner.yml
project: trading-platform          # job namespace (default: folder name)
sql_dialect: snowflake             # tried first, other dialects are fallbacks
sql_namespace: snowflake://acme    # namespace for tables whose system is unknown
exclude: ["tests/**", "**/fixtures/**"]
parser_backend: auto               # auto | lexical | treesitter
min_confidence: 0.0
include_dynamic: true              # report runtime-only sources as dynamic://...
include_literals: true             # classify free-standing string literals
infer_cooccurrence: true           # low-confidence flows for unexplained writes
workers: 8
rule_files: [lineage-rules.yml]
disabled_rules: ["generic.*"]      # glob over rule ids, see `lineage-scan rules`
column_lineage: true
infer_schemas: true                # learn schemas from DDL / dbt in the repository (--no-schema-inference)
cross_module: true                 # follow Python data-flow into project modules (--no-cross-module)
cache: false                       # incremental scans (--cache / --no-cache)
cache_dir: .cache/lineage          # default: per-user cache directory (--cache-dir, implies --cache)
schema_files: [dbt/target/catalog.json, exports/information_schema_columns.csv]   # --schema PATH
areas_file: docs/areas.yml         # the areas Entitix makes data models of (default: .lineage-areas.yml)
```

A complete example lives in [examples/.lineage-scanner.yml](https://github.com/Mateko/lineage-scanner/blob/main/examples/.lineage-scanner.yml).

## Extending

**Add a library with YAML** - no code required ([docs/RULES.md](https://github.com/Mateko/lineage-scanner/blob/main/docs/RULES.md) documents the full syntax):

```yaml
# lineage-rules.yml
rules:
  - id: acme.feeds.prices
    patterns: ["acme.feeds.load_prices", "*.load_prices"]
    kind: market_data
    mode: read
    target: "{symbol|0}"          # keyword `symbol` or first positional argument
    namespace: acme-feed
  - id: acme.lake.write
    patterns: ["*.write_to_lake"]
    kind: object_store
    mode: write
    target: "s3://acme-lake/{table|0}"
```

**Plugins** - publish a package with any of these entry points:

```toml
[project.entry-points."lineage_scanner.rules"]
acme = "acme_lineage:rules"            # callable returning CallRule / AssignmentRule objects
[project.entry-points."lineage_scanner.extractors"]
cobol = "acme_lineage:CobolExtractor"  # Extractor subclass (takes ExtractionContext)
[project.entry-points."lineage_scanner.exporters"]
collibra = "acme_lineage:CollibraExporter"
[project.entry-points."lineage_scanner.schema_providers"]
hive = "acme_lineage:HiveMetastoreProvider"  # SchemaProvider subclass (takes the SqlAnalyzer)
```

## Limitations

Static analysis cannot see everything; the scanner is explicit about what it guesses.

- Values only known at runtime (config services, CLI args, user input) appear as `dynamic://` datasets or
  `{placeholder}` templates rather than concrete names.
- Cross-module data-flow is Python-only and follows direct calls of project functions and methods on tracked
  instances; higher-order calls (callbacks, `map(f, ...)`), dynamic imports, `*args`/`**kwargs` forwarding and
  parameter defaults are not followed. Other languages link modules by dataset identity (the same
  table/path/topic), not by call graphs.
- Branches are not modelled (straight-line, last-assignment-wins semantics).
- `SELECT *` over a table whose schema is nowhere in the repository (and not passed with `--schema`) has no
  column lineage. SQL embedded in application code does not contribute schemas to the catalog.
- Stored procedures with procedural control flow fall back to regex extraction.
- ORM models: SQLAlchemy, SQLModel and Django (Peewee models name their tables but declare no columns to the
  scanner); `declared_attr` columns and single-table inheritance are not followed, and a Flask-SQLAlchemy model without
  a `__tablename__` has none. A Django model whose base is a model of another library (django-taggit's
  `TaggedItemBase`) has the fields it declares, not those of that base; Django's types are PostgreSQL's whatever
  database the settings name. Queries are read where the code names the model: a function that is given the model
  as an argument (`db.query(model)`) is a dynamic source, and rows loaded through a SQLAlchemy relationship
  (`user.orders`) or a Django foreign key (`check.project.name`) are no read of its table; Django's related managers
  (`check.ping_set.all()`) are.
- Routes: FastAPI, Flask and Django, with literal prefixes (a Django prefix from the settings, `path(settings.BASE_PATH,
  ...)`, is taken to be empty, as it is by default). A row a dependency gives a handler is not followed through
  functions of the code base (`return profile(user)`) nor its relationships, and what `PUT`, `PATCH`, `DELETE` and a
  changing `POST` return counts as an acknowledgement, not as data. Django's URL patterns built by a function (NetBox's
  `get_model_urls(...)`) are not followed, nor the format suffixes and the API root of a router; the resolvers of
  GraphQL are no routes. A view whose bases are in a module that names neither Django nor Django REST framework is taken
  to be handled by the framework. aiohttp and Spring routes are listed as they are declared, without the flows of their
  handlers.
- Express: routes need the `treesitter` extra; without it they are listed as they are declared. A handler is linked to
  the tables it queries itself or through functions of its module, not through services of other modules, nor through
  Prisma, Sequelize, TypeORM or Mongoose. Paths given as regular expressions, routes registered in loops or by functions
  of the code base (NodeBB's `setupPageRoute(app, path, ...)`), and what middleware reads are not followed; a prefix only
  the running program knows is left out. A framework of the code base's own over Express (Unleash's `Controller` with
  `this.route({ method, path, handler })`) is not followed. Fastify, Koa and NestJS routes are listed as they are declared.
- A number in a path is an id (`/users/42` is `/users/{id}`), also where it is a version: `/api/2014/classes` and
  `/api/2024/classes` are one endpoint.
- Which column is which field of an API is told by their names (`group_name` is the `name` of `groups`), where data flow
  says that rows reach the endpoint. A field computed or renamed in code has no column, and an update whose handler
  loads its row through a helper that says nothing of its model (no `-> Check` annotation) is taken to change the table
  its resource is created in.
- Columns of views and models inferred from their queries have names, not types: types are not propagated through
  SQL. Payload fields are the top-level ones (a nested object is one field, typed by its schema's name);
  `$ref`s into other files are not followed.
- Terraform: only local module sources (`./`, `../`) are instantiated - registry, git and HTTP modules are code
  outside the repository, so their outputs stay unknown (`{module.vpc.vpc_id}`); a module directory has at
  most 64 instances. In a module nobody calls, a resource whose `for_each` is empty by default is reported
  once with `{each.key}`. A condition that stays unknown is taken to be true when its other branch is empty
  (`local.enabled ? x : ""`), like a `count` that stays unknown. Provider-computed attributes (`.arn`, `.id`)
  stay unknown; `.tf.json` files are read as plain JSON configuration.
- CloudFormation: `Fn::If` takes its first branch, nested stacks, macros other than SAM and Step Functions state
  machines are not followed; IAM grants are recorded as references, never as reads or writes. Kafka Connect
  include lists and routing written as regular expressions cannot be expanded to concrete tables or topics.
- Airflow: DAG factories are unrolled when their inputs are literals or module constants - DAGs generated from
  a file read at import time, or from an API, are not; SQL inside an unrolled task keeps the loop variable as a
  placeholder (`mart.{name}`), only ids are evaluated. Dynamic task mapping is one task.
- Dagster: custom IO managers (a `handle_output` of their own) and resources built by functions or configured in
  run config / YAML leave assets logical (`dagster://...`); conditionals (`a if prod else b`) give both branches
  without telling deployments apart, only dictionaries selected by the environment do. Op outputs, partitions,
  `input_manager_key` and dbt / other integration assets are not resolved. Prefect: subflows are flows of their
  own, not tasks of the calling flow.
- Step Functions: a definition with `${Name}` placeholders is analysed where it is deployed (SAM / CloudFormation
  `DefinitionUri`, Terraform `templatefile`) - one deployed only by the CDK or the CLI has no lineage; a final
  definition that a template also deploys is reported under both names. Lambda invocations are compute, not
  data: what a function does is the lineage of its code. DMS: wildcard selections are one database-level flow;
  a relational replication that keeps every name maps tables onto themselves (no flow).

## Development

```bash
uv sync --all-extras          # runtime + tree-sitter + dev tools
make check                    # ruff + mypy --strict + pytest with coverage
make demo                     # scan tests/fixtures/sample_repo into ./lineage-report
pre-commit install
```

Project layout:

```text
src/lineage_scanner/
  domain/       immutable model, naming (OpenLineage style), redaction, LineageGraph
  discovery/    file walking (.gitignore), language detection
  analysis/
    sql/        sqlglot analyzer, templating (dbt/Jinja/params), SQL -> domain mapper
    code/       CodeModel, frontends (python-ast, tree-sitter, lexical), rules, literals, dataflow
  extractors/   one adapter per file family + registry (composition root)
  pipeline/     Scanner facade, parallel execution
  exporters/    JSON, OpenLineage, HTML, Mermaid, DOT, CSV, Markdown
  cli/          Typer application
tests/          unit + integration tests, polyglot sample repository fixture
```

## License

MIT © [Entitix](https://entitix.tech) - see [LICENSE](https://github.com/Mateko/lineage-scanner/blob/main/LICENSE).
