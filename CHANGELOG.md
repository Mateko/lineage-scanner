# Changelog

## 0.6.0 - unreleased

### Added
- The OpenLineage events say all a scan knows, so Entitix and other tools need no format of their own: what a dataset is
  (`datasetType`), keys and nullability (`ddl_constraints`, as ddl-harvester sends them), where a schema is declared, where
  in the code each use of data and each flow is and how sure it is, and the areas of `.lineage-areas.yml`. The custom
  facets are described in `spec/facets`. A dataset no job reads or writes is a `DatasetEvent`.
- `--schema ddl.ndjson` reads the OpenLineage file of ddl-harvester. A table named without its database or schema gets the
  name and namespace it has there, where only one table can be meant.
- `emit` sends `lineage.ndjson` as it is, and with `--batch` in one request.
- A row a FastAPI dependency gives a handler (`user: User = Depends(get_current_user)`, `CurrentUser`) is followed to the
  response, column by column: `GET /me` shows which columns of `users` it returns. A row returned whole has the attributes
  of the response model, or all its columns where none is declared. Detector `web.dependency`, medium confidence.
- The OpenLineage events name the files that could not be read, or not completely (facet `lineageScanner_diagnostics` of
  the first job).

### Fixed
- `except ValueError, TypeError:` (Python 3.14) no longer costs a file its data flow where the scanner runs on an older
  Python.

### Changed
- A scan writes `lineage.ndjson` by default instead of `lineage.entitix.json`.

### Deprecated
- The format `entitix`: import `lineage.ndjson` into Entitix, format *OpenLineage*. It goes in the next minor version.

## 0.5.0 - 2026-12-21

### Added
- Express routes (JavaScript, TypeScript; needs the `treesitter` extra) with the path and methods they are served under:
  `app.get`, `router.route(path).get(...).post(...)`, `all`, arrays of paths, routers mounted across modules with
  `app.use(prefix, router)`, made by a function (`createRouter(deps)`), given to one (`require("./routes")(app)`) or
  held by a class (`new UserRoutes().router`). They are endpoints the code base serves (`role=server`): directus has
  273, Flowise 326.
- A route's handler is found where it is written: inline, a function or a method of another module, wrapped
  (`asyncHandler(list)`) or bound (`users.list.bind(users)`). It is linked to the tables it queries itself: the request
  to what it writes, rows to `res.json(...)` and `res.send(...)`, awaited, in a callback or in `then`. What it reads of
  `req.body`, `req.query` and `req.params`, and the object it answers with, are the attributes of the endpoint.
- Data flow in JavaScript and TypeScript follows parameters and results of the module's functions, destructuring
  (`const { rows } = await ...`), `{ name, email }`, spreads, arrays, template strings, callbacks and `for ... of`.

### Changed
- A table whose rows only choose what is deleted (`DELETE FROM posts WHERE user_id IN (${ids})`) is no source of the
  table they are deleted from.

### Fixed
- A file with text that only looks like SQL no longer loses its lineage where the parser of sqlglot fails on it with an
  error of its own (`IndexError`, `AttributeError`): the statement is read by the fallback, as other unparsable ones.
- A module with a Dagster asset whose key is not known statically (`key=IMPORTED_KEY`) no longer fails: the asset is
  named after its function.
- An address with an index in it (`http://localhost:${apis[0].port}/items`) no longer fails its file.
- Columns and the nodes of a limited chart are in the same order in every run; reports of the same code are the same.

## 0.4.0 - 2026-12-21

### Added
- SQLModel classes with `table=True` are tables: named after the class unless they have a `__tablename__`, with the
  columns of their fields and of the data models they inherit from, typed as SQLModel creates them (`max_length`,
  `max_digits`, `sa_type`, `sa_column`, `foreign_key`, `sa_column_kwargs`). Their queries are read like SQLAlchemy's,
  and `Item.model_validate(...)` is a new row, `item.sqlmodel_update(...)` an update.
- Models inherit the columns of mixins and bases declared in other modules, also where a package imports with `*`.
- A parameter annotated with an `Annotated[..., Depends(...)]` alias of another module (`CurrentUser`) is no part of a
  request.
- Django models are tables, with the columns Django creates for them: the key it adds (`DEFAULT_AUTO_FIELD`, an
  `AppConfig`'s `default_auto_field`), the fields of abstract bases (`None` removes one), foreign keys as `<name>_id`
  typed as the key they refer to, many-to-many fields as tables of their own, children of concrete models with
  `<parent>_ptr_id`, proxies as their parent's table, names from `Meta.db_table` or the app label. The models of
  `django.contrib` a project uses (`auth_user`, `django_session`, ...) are tables too, and `AUTH_USER_MODEL` replaces
  `auth_user`.
- Django's queries are reads, inserts, updates and deletes of these tables (detector `django.orm`):
  `Check.objects.filter(project__owner=user)`, `Q(...)`, `order_by("-created")`, `values_list(...)`,
  `get_object_or_404(...)`, `get_or_create`, `update`, `delete`, `bulk_create`, `check.save(update_fields=[...])`,
  related managers (`check.ping_set.create(...)`, `order.tags.add(tag)`), and `self` in the methods of a model. A lookup
  through a relation reads the table it joins; a row given to a query is a use of its key.
- Django's routes, read from its URLconfs as Django resolves them from `ROOT_URLCONF`: `path`, `re_path`, `include` of
  a module, a list or a router's `urls`, names relative to the folder of `manage.py`, a prefix from the settings
  (`BASE_PATH`) as empty. Function views (the methods of `require_POST`, `api_view` and of what their body tells apart),
  class-based views, the generic views of Django and Django REST framework with the methods they handle, and the
  viewsets of its routers with their list and detail routes, `lookup_field` and `@action`s are endpoints the code base
  serves (`role=server`): NetBox has 932 routes, its REST API with the paths Django serves (`/api/dcim/sites/{id}`).
- What the framework does for a route reads or writes the view's model (detector `django.view`): `list`, `retrieve`,
  `create`, `update`, `destroy` and `ListView` ... `DeleteView`, with the fields of the view's serializer (`fields`,
  `"__all__"` in DRF's order, `exclude`, read- and write-only fields) or form (`form_class`, `fields`) as the endpoint's
  attributes and their columns (`product_id>product`); also where a method all views share ends in `super().list(...)`.
- What Django's views are sent: the forms and serializers they fill from the request, the keys they read of
  `request.POST`, `request.data` and `request.GET`, the Pydantic models they validate and what the functions they hand
  the request to read; `form.save()`, `serializer.save()` and `perform_create` insert or update the rows of their
  model. In a view's methods `self.get_object()` reads a row by the route's lookup and `self.get_queryset()` the table.
- A function annotated to return rows of a model (`-> Check`, `Check | None`, `tuple[Check, bool]`) returns rows of
  it: what its callers set and save is an update of that table, not a guess of the resource's (20 updates of the
  Entitix repository).
- Django's management commands run by themselves (`entry_point`).

### Changed
- The Entitix file leaves out what modules lend - the modules the handlers reach, the functions other modules call -,
  not every module that is no handler: Saleor's mutations, tasks and commands are processes, the loaders, resolvers
  and utilities other modules call are not (379 processes instead of 631).
- What is done to an item stays with its resource in the Entitix file whichever module serves it
  (`projects/{code}/add_slack` is of the `projects API`), and so does a part of it a module of many pages serves.
- A function that handles several endpoints answers each with its own request only: polar has 52 flows fewer from a
  path of a handler to another path of it.
- The imports and classes of a module are found by walking its statements, not every node of its tree.
- Co-occurrence no longer guesses that a table read before rows are written through an ORM is their source: a scan of
  healthchecks has 8 flows instead of 193, polar 284 guesses fewer.
- What is set on a new row before it is saved (`user = User(); user.name = ...`) is inserted, not updated.
- The patterns that choose which Python files the ORM and application pre-passes read start with literals, and a module
  both read is parsed once per scan: on polar they match its files in 0.5 s instead of 2.6 s.

### Fixed
- A scan no longer aborts with a `RecursionError` where the result of a call of another module is given to the same call
  again (`self.seen = advance(self.seen)`), as in healthchecks and NetBox.

## 0.3.0 - 2026-12-19

### Added
- Columns and API attributes: column types, nullability, primary keys and descriptions are kept from DDL, dbt
  `catalog.json`, properties YAML and `manifest.json` (`data_type`, `description`, `not_null` / `primary_key`
  constraints, `not_null` tests), `--schema` mapping files, `information_schema` CSV and tables declared as
  infrastructure (Glue, Athena views, BigQuery, Snowflake, Databricks, S3 Tables), and completed across sources.
- OpenAPI 3 / Swagger 2 endpoints get the fields of their request and response bodies, AsyncAPI 2 / 3 channels
  those of their message payloads (JSON Schema or Avro), typed as Entitix harvests OpenAPI and Avro documents.
- `lineage.json` lists the fields of datasets under `schemas` (report schema 1.2); OpenLineage `schema` facets
  carry field types and descriptions, on inputs too; the Entitix import file gives entities their declared
  columns with types, nullability, primary keys and descriptions, API endpoints and topics their attributes.
- SQLAlchemy models are a source of table schemas: declarative models (`Column`, `mapped_column` with `Mapped[...]`,
  Flask-SQLAlchemy's `db.Column`, mixins of the same module) and `Table(...)` objects give their tables' columns,
  typed as the database names them (`VARCHAR(255)`, `TIMESTAMP WITH TIME ZONE`), with nullability, primary keys,
  comments and foreign keys. Read with `ast`, nothing is imported; modules without models are no input of the
  schema catalog, so editing them keeps it cached.
- The queries of SQLAlchemy models are reads and writes of their tables, with the columns the code names:
  `session.query(...)` chains, `select` / `insert` / `update` / `delete` run by `execute`, `session.get`, new rows,
  attributes set on rows, `session.delete`, Flask-SQLAlchemy's `Model.query` (detector `sqlalchemy.orm`).
- The routes of FastAPI and Flask applications with the path they are served under, router and blueprint prefixes composed
  across modules (detector `web.route`, `role=server`), and flows between an endpoint and the tables its handler uses,
  through functions of other modules too.
- The fields those endpoints return and are sent, from the Pydantic models and returned dictionaries of the code, typed as
  in OpenAPI; and which column is which field: the flows between endpoints and tables have columns.
- The revisions of an Alembic environment are the tasks of one workflow, in their order, titled with their messages.
- Accesses found in SQL list the columns a statement writes, selects and filters by (`columns`, `condition_columns`);
  flows in `lineage.json` have the function they are in (`scope`).
- The Entitix import file is divided into areas, at most 40, a data model each, where a code base has more than 20 entities: by
  what its processes change, the APIs they serve, foreign keys, the modules that declare the tables, the folders the code is
  in and names. `lineage-scan areas` writes the proposal to `.lineage-areas.yml` (setting `areas_file`), where people
  rename, merge and split areas and put them in other systems; scans follow it, and the command adds what it does not name
  yet.
- Schemas keep foreign keys (`references` in `lineage.json`), of SQLAlchemy models and of DDL.
- TypeScript and JavaScript functions bound to names, members of objects and methods of classes are scopes of their own
  (`usersApi.list`); text an interface shows (`placeholder`, `aria-label`) is no data path.

### Changed
- The Entitix import file names entities as their systems name them, as Entitix's own data models do: topics and
  queues by name, files by path, market data by vendor and instrument; tables keep their SQL name, objects their
  URI. Datasets of two systems with one name are named with their system (`orders · warehouse`). The URI stays in the
  description. A scan exported by 0.2.0 imports under the old names, so its entities stay next to the new ones.
- An API is an entity per resource in the Entitix import file (`users API`, `orders API`; with the host for the API of another
  system), whose columns are the fields its endpoints return and are sent, or the parameters of its calls where nothing
  declares them. Paths are in its description.
- Processes in the Entitix import file say what is done: `Manage orders · <repository>` for the requests to an API the code
  serves, with a step per request (`Create order`) that maps the fields it stores or returns; `Load prices ·
  <repository>` for any other module, with its functions as steps. Permission checks, logs, the clients of the served API,
  helper modules, database migrations (Alembic, Django, Rails, Flyway, golang-migrate), seeds and jobs that only name data
  stores are no longer processes or steps.
- What a step does in the Entitix import file is a create, read, update or delete of the columns the code names,
  instead of a read or write of `*`, which is left for datasets that declare no column.
- The Entitix import file documents what the code base does with data: the evidence of its tests is left out, and
  a dataset is an entity when the code reads, writes or calls it, or a schema declares it, and some evidence is
  sure of it (a URL or a connection string the code only mentions, a string that only looks like a path, a name
  that is only a placeholder and the files of a web site are left out). A database is the data source of its
  tables, not an entity; `*` has the type `ALL`.
- Strings are no longer taken for paths when prose or a header surrounds the path (`e.g. /data/x.csv`,
  `attachment; filename=x.json`), nor are the tool files a configuration names (`../tsconfig.json`,
  `requirements*.txt`) taken for data; SQL over the catalog of a database (`information_schema`, `pg_catalog`,
  `pg_*`, `sqlite_master`) reads no table.

### Fixed
- A scan no longer reads the reports of the last one: the output directory is skipped when it is inside the
  scanned repository, and `lineage-report/` always.
- An empty string in double quotes (`name != ""` in BigQuery) is no longer a column without a name.

## 0.2.0 - 2026-12-16

### Added
- Schema-aware column lineage: a schema pre-pass learns table schemas from DDL, views/CTAS and dbt models
  (resolved in dependency order), dbt properties YAML, `target/catalog.json` / `manifest.json` and seeds next
  to `dbt_project.yml`, and explicit files (`--schema`, `schema_files`: dbt artifacts, JSON/YAML mappings,
  `information_schema` CSV, DDL). `SELECT *` expands through chains of views and models.
- INDIRECT column lineage following OpenLineage: `FILTER`, `JOIN`, `GROUP_BY`, `SORT` (dataset-level) and
  `WINDOW`, `CONDITIONAL` (per column). Exported in the facet's `dataset` list and `transformations[].type`.
- Column lineage for `MERGE`, `UPDATE` and `SELECT ... INTO`.
- `lineage_scanner.schema_providers` entry point; `--no-schema-inference`; "Known table schemas" in the summary.
- Cross-module data-flow for Python: modules export symbolic summaries that are linked after extraction over
  the project call graph. Data returned, written or read by functions imported from other project modules
  (including re-exports, relative imports, instance methods and parameterised paths / SQL such as
  `f"select * from {table}"`) is resolved at each call site - also inside one module, so `run("2024-01-02")`
  names the files `run` writes. Detector `dataflow.linked`; `cross_module` / `--no-cross-module`;
  `ScanResult.linked`.
- Relative imports (`from .lake import load`) are resolved by the Python frontend.
- Incremental scans (`--cache`, `--cache-dir`, `cache` / `cache_dir`): per-file results in a SQLite database,
  keyed by content and scan context and reused while their dependency trace (table schemas looked up, imports
  resolved) still verifies; the schema catalog is cached as a whole. Safe whitelisting codec instead of
  pickle. `ScanResult.cache` and a "Cache" row in the scan summary.
- CloudFormation / SAM templates (YAML and JSON, intrinsic functions resolved): data stores, Firehose,
  event source mappings, SNS subscriptions, S3 notifications, EventBridge rules and Pipes, Glue tables and
  crawlers, Athena named queries, Lambda environment variables, SAM events and policies, IAM grants.
- Kubernetes resources of data operators: Strimzi `KafkaTopic` / `KafkaConnector`, AWS Controllers for
  Kubernetes, Crossplane (AWS, GCP, Azure), Config Connector (Pub/Sub subscriptions with BigQuery / Cloud
  Storage delivery, BigQuery jobs), CloudNativePG and Zalando Postgres.
- Kafka Connect connectors (REST JSON, `.properties`, Strimzi): Debezium, JDBC, MongoDB, MirrorMaker 2 and
  FileStream sources; JDBC, S3, GCS, BigQuery, Snowflake, Elasticsearch / OpenSearch, MongoDB, HTTP and
  FileStream sinks; `RegexRouter` / `ByLogicalTableRouter` routing.
- AWS ARNs and SQS queue URLs resolve to the same datasets as Terraform resources.
- Airflow task jobs (`<dag_id>.<task_id>`) with parent DAG and upstream tasks; findings are attributed to the
  task whose code produced them; `inlets` / `outlets`, asset schedules and `@asset`. The OpenLineage export
  adds `parent` and `jobDependencies` run facets.

- Terraform is parsed with a tolerant HCL parser and evaluated per module: variables (with `terraform.tfvars` /
  `*.auto.tfvars`), locals, references across the module's files, `for_each` / `count` instances, `dynamic`
  blocks, conditionals, for-expressions and built-in functions including `file()`, `fileset()` and
  `templatefile()` (confined to the repository). Module symbols are a repository fact traced by the incremental
  cache.
- Tables and views declared as infrastructure: Glue (`aws_glue_catalog_table`, `AWS::Glue::Table`, Crossplane
  `CatalogTable`, Athena views decoded from `ViewOriginalText`), S3 Tables, BigQuery (`google_bigquery_table`,
  Config Connector `BigQueryTable`, Crossplane `Table`; legacy SQL references rewritten), Snowflake tables /
  views / materialized views / dynamic tables, Databricks `databricks_sql_table`. Their columns feed the schema
  catalog (`InfrastructureSchemaProvider`), view SQL becomes lineage into the view, external locations flows
  into the table.
- Terraform BigQuery jobs and scheduled queries, Athena named queries, Snowflake tasks and pipes, Redshift Data
  statements.
- AWS Step Functions: standalone ASL files, CloudFormation / SAM (`Definition`, `DefinitionString`,
  `DefinitionUri` with `DefinitionSubstitutions`) and Terraform state machines. Task states are jobs
  `<state machine>.<state>` with parent and upstream states (OpenLineage `parent` / `jobDependencies`); Athena,
  Redshift Data, S3, DynamoDB, SQS, SNS, EventBridge, Kinesis, Firehose and HTTP integrations, Distributed Map
  readers and writers.
- AWS DMS: endpoints and replication tasks / configs in CloudFormation and Terraform; table mappings
  (selection, exclusion, transformation rules) give table-level flows to relational, S3, Kinesis, Kafka,
  DynamoDB, Redshift, OpenSearch and DocumentDB targets.
- `RepositoryFacts.files`: documents may read other repository files (traced by the incremental cache).
- Airflow DAG factories: `for` loops over literals / module constants and calls of DAG-building functions
  (`globals()[name] = make_dag(name, table)`) are unrolled into one DAG per iteration / call, with DAG ids, task
  ids, group ids and assets evaluated from the bindings (f-strings, `+`, `%`, `.format`, subscripts, `.items()`).
- dag-factory YAML (list and mapping task formats, task groups, dependencies): tasks are jobs; operator arguments
  go through the code rules and `bash_command` through the shell analysis.
- Dagster: `@asset`, `@multi_asset`, `@graph_asset` (keys, `key_prefix`, groups, upstream assets from parameters,
  `ins` and `deps`) are task jobs `<group>.<key>` writing `dagster://<key>`; ops of `@job` / `@graph` are tasks
  ordered by passed results (`.alias()` included).
- Prefect: `@flow` / `@task` (direct calls, `.submit()`, `.map()`, `.with_options(name=...)`), ordered by passed
  results and `wait_for`; flow names follow Prefect's default (`_` -> `-`).
- `analysis/code/orchestration.py`: the workflow model shared by Airflow, Dagster and Prefect (`Dag.framework`,
  `AssetRef.namespace`, `passed_results`).
- SQL whose engine is known is parsed in that dialect first (`SqlContext.dialect`, inferred from the system);
  `bigquery.Client().query` / `read_gbq` SQL lives in the `bigquery` namespace.
- Terraform module calls with local sources are instantiated: a called directory is evaluated once per call
  instance (`for_each` / `count`, nested calls) with the call's arguments converted to the variable types
  (`optional()` attribute defaults, `nullable = false`), `module.<name>.<output>` evaluates the child's outputs,
  `path.root` names the root module. Findings carry `module.<name>...` addresses and `terraform_root_module`;
  `TerraformSymbols.instances`, `ModuleInstance`; the cache traces a module's instances.
- Dagster IO managers: an asset is named where its IO manager stores it - S3, GCS and ADLS2 pickles, filesystem,
  Polars Parquet / Delta, project `UPathIOManager` subclasses (`<base>/<key>`), Snowflake, BigQuery, DuckDB, Delta
  Lake and Iceberg (table `key[-1]` in `metadata["schema"]` / the configured schema / `key[-2]`). Resources of
  `Definitions` / `with_resources` are evaluated with module constants, imports from project modules, `EnvVar` /
  `os.getenv` and `.configured(...)`; a code location covers its directory and the modules it imports, test files
  bind nothing. Environment-selected resources give every deployment (`deployment` attribute) and flows stay within
  one. Assets returning nothing stay `dagster://<key>`. `DagsterIndex` (`RepositoryFacts.dagster`, traced and
  cached like the schema catalog), `asset_outputs`, `AssetRef.dataset` / `attributes` / `variants`.
- `SchemaProvider.prepare(files)`: an optional hook called with every file the provider supports before
  `inputs` / `collect`; the infrastructure provider uses it to see Terraform module calls.
- `entitix` output format, written by default: `lineage.entitix.json` imports into [Entitix](https://entitix.tech)
  (*Import*, format JSON) as a data model of entities, columns and data stores, a process per job (the tasks of a
  workflow as its steps in dependency order) and step-column mappings carrying every column-to-column flow. A column
  a step maps to several targets gets a step per target (`<step> → <target>`), since Entitix keeps one target per
  column, step and usage. Checked against Entitix's import (`tests/entitix_import.py`).

### Changed
- lineage-scanner is developed by [Entitix](https://entitix.tech). OpenLineage events and facets name their
  producer `https://entitix.tech/lineage-scanner/<version>` (was `urn:lineage-scanner:<version>`). The HTTP user
  agent, `--version`, the HTML and Markdown reports and the package metadata (authors, `[project.urls]`) refer to
  Entitix.
- README: "Use the results in Entitix". `formats` marks the formats Entitix imports, and a scan that writes the
  Entitix import file says how to import it on stderr (`Exporter.imports_into_entitix`).
- Terraform: a conditional whose condition is unknown takes its non-empty branch when the other is empty
  (`local.enabled ? x : ""`), and unknowns from operators are named by their operand (`{var.prefix}` instead of
  `{expr}`). In a called module, a `for_each` / `count` known to be empty creates no instance.
- `TerraformSymbols.symbol` takes a module instance key (a directory still names its root instance).
- Detectors of declared workflow assets are named per framework (`airflow.inlet`, `dagster.outlet` ...).
- Every schema provider that supports a file reads it (previously only the first).
- Tables of query engines are named canonically everywhere: BigQuery `dataset.table` (project dropped), lower
  case for Glue, BigQuery, Snowflake, Databricks and Redshift.
- Terraform names that reference variables or other resources are evaluated (`{var.id}` when unknown) instead of
  falling back to the resource label.
- `build_context`, `ExtractorRegistry.create`, `ScanCache.partition` and `verify` take a `RepositoryFacts`.
- JSON report schema 1.1: column mappings carry `type` (`DIRECT`/`INDIRECT`); dataset-level mappings have
  `"target": null`.
- `LAG`/`LEAD`/`FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE` are `TRANSFORMATION`, not `AGGREGATION`.
- JSON report: jobs may carry `path`, `parent` and `upstream`.
- Co-occurrence inference pairs reads and writes only within one resource / connector / Kubernetes object of a
  configuration document.

### Fixed
- Configuration files with many entries no longer take quadratic time (line numbers are looked up only for
  findings).
- Statements with correlated subqueries, `HAVING` on a name that is both an alias and a column, or columns
  missing from a known schema no longer lose all column lineage.

## 0.1.0 - 2026-12-10

Initial release.

- Polyglot static scanner: Python (AST), SQL/dbt (sqlglot), notebooks, JVM, JS/TS, Go, .NET, Rust, Ruby, PHP,
  R, Julia, MATLAB, shell, configuration files, OpenAPI/AsyncAPI, Terraform.
- Three frontends (python-ast, tree-sitter, universal lexer) over a shared intermediate representation.
- ~300 declarative rules including market-data vendors and execution APIs; YAML rule files and entry-point plugins.
- Table and column-level SQL lineage, taint-based data-flow with inter-procedural summaries.
- Exporters: JSON, OpenLineage, HTML, Mermaid, DOT, CSV, Markdown; OpenLineage HTTP emitter.
- CLI: `scan`, `inventory`, `impact`, `emit`, `rules`, `languages`, `formats`.
