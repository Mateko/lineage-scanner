# Research and design decisions

Research carried out before implementation (December 2026), the options considered and the decisions taken.
Section 5 covers the research for 0.2 (schema-aware and indirect column lineage).

## 1. Landscape

| Tool | What it does | Take-away for this project |
|---|---|---|
| [sqlglot](https://github.com/tobymao/sqlglot) (v30) | Pure-Python SQL parser/transpiler for 20+ dialects, with an optimizer (`qualify`, scopes) and a `lineage()` module | Best available SQL foundation; DataHub's column-level lineage is built on it |
| [DataHub SQL parser](https://datahub.com/?p=11072) | Column lineage from queries on top of sqlglot, schema-aware | Confirms sqlglot as the industry choice; schema info improves `SELECT *` |
| [SQLLineage](https://github.com/reata/sqllineage) | Table/column lineage from SQL via sqlfluff/sqlparse + networkx | SQL-only; warns column lineage is inaccurate without schema |
| [OpenLineage](https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet/) | Open standard: Run/Job/Dataset events, facets, naming conventions | Use its object model and naming; export `RunEvent`s with `columnLineage` |
| Marquez / DataHub / OpenMetadata / Atlan / Dataplex | Lineage backends consuming OpenLineage | Integration through OpenLineage instead of bespoke connectors |
| dbt-colibri, dbt-column-lineage-extractor | dbt-specific column lineage via sqlglot + manifest | dbt support must understand `ref`/`source`/`config` templates |
| [tree-sitter](https://tree-sitter.github.io/) + per-language wheels | Incremental, error-tolerant parsers with Python bindings (`tree-sitter` 0.27) | Precise multi-language parsing; grammars differ, so a grammar-agnostic walker is needed |
| tree-sitter-language-pack (v1-2.x) | 160-300 grammars, but downloads parsers on demand | Rejected as a hard dependency: runtime downloads are unacceptable for offline/CI scanning |
| Spline, Manta, Solidatus, Collibra | Runtime agents or commercial code scanners | Runtime capture needs execution; static scanning complements it |
| Academic / patents (DepMiner, RefExpo, "code lineage" patents) | IDE-based dependency graphs, rule-based code lineage | Rules + data-flow over a neutral IR is the established static approach |

Key facts verified hands-on:

* `sqlglot.lineage.lineage(None, query, schema={})` returns a node per projection; unaliased projections are
  named `_col_N`; leaves carry the source `exp.Table`, so transformation types can be derived from the path.
* `COPY` carries its direction in `args["kind"]`; table functions such as `read_parquet('x')` appear as
  `exp.Table(this=<Func>)`; driver placeholders like `%s` break parsing and must be normalised.
* tree-sitter grammars consistently expose an `arguments` child on call-like nodes across Java, JS/TS, Go, C#,
  Rust, Ruby, PHP, Scala and Kotlin - enough for a generic walker.
* The OpenLineage `columnLineage` facet (v1.2.0) maps output fields to input fields with `DIRECT`
  transformation subtypes `IDENTITY | TRANSFORMATION | AGGREGATION`.

## 2. Decisions (lightweight ADRs)

### ADR-1: One intermediate representation for all languages
*Context:* "Every language" is unbounded; writing per-language detectors does not scale.
*Decision:* Frontends translate code into `CodeModel` (calls, arguments, assignments, returns, literals). All
rules and the data-flow analysis run on the IR.
*Consequence:* Supporting a language = a syntax profile (lexer) or a grammar module (tree-sitter).

### ADR-2: Three frontends with graceful fallback
Python uses the stdlib `ast` (exact, zero dependencies, enables constant propagation). Other languages use
tree-sitter when the optional extra is installed, else a regex lexer that understands comments, strings and
call structure. Failures fall back automatically.

### ADR-3: Declarative rules with templates and priority tiers
Rules are data (`CallRule`): glob patterns over a normalised callee, a target template over arguments,
a value filter and a mode strategy. Only the highest-priority tier that produced a target applies, which lets
very generic heuristics (`*.query*` + "value is SQL") coexist with precise library rules. Language-specific
packs are scoped to their languages to avoid cross-language false positives (e.g. Ruby's `open`).

### ADR-4: sqlglot for SQL, with dialect fallbacks and a regex safety net
Statements are split with the dialect tokenizer to keep line numbers and isolate errors. The configured
dialect is tried first, then common dialects. Unparseable statements fall back to regex extraction with
reduced confidence.

### ADR-5: OpenLineage naming and export
Datasets are `(namespace, name)` following OpenLineage conventions; jobs are source files. Credentials are
stripped by construction. Export produces deterministic `RunEvent`s (UUIDv5 run ids).

### ADR-6: Heuristic data-flow with explicit confidence
Taint propagation over evaluation-ordered events, function summaries to a fixpoint, and co-occurrence
inference only as a low-confidence fallback for small modules. Every edge records its detector and
confidence so users can trade precision for recall (`--min-confidence`, `--no-inference`).

### ADR-7: Domain-first, immutable, picklable
Frozen slotted dataclasses and a custom immutable `Attributes` mapping make results hashable, de-duplicable
and transferable between worker processes.

## 3. Validation

* 200+ unit and integration tests, including a detection matrix (24 ecosystems), a polyglot sample repository
  (Python, Spark, SQL, dbt, Java, TypeScript, Go, Scala, R, notebook, YAML, `.env`, OpenAPI, Terraform, shell,
  docker-compose, Airflow, CloudFormation / SAM, Strimzi Kafka Connect, a Terraform BigQuery module) with
  expected cross-language lineage, a secret-leak check across every output format and sequential/parallel
  equivalence.
* The HCL parser read 132k lines of public Terraform (Cloud Foundation Fabric, terraform-google-bigquery,
  cloudposse terraform-aws-glue, terraform-aws-modules s3-bucket and rds) without an unreadable attribute.
* Stress tests on real projects (sqlglot, networkx, mypy - up to ~900 files in ~2s) used to tune precision:
  language scoping, shape-dependent filters without dynamic targets, library-prefixed dataframe readers and
  bounded co-occurrence inference.

## 4. Roadmap

* ~~Schema-aware column lineage (`SELECT *` expansion) from dbt `catalog.json`, information_schema dumps or DDL.~~
  (0.2, see section 5)
* ~~`INDIRECT` column lineage (filters, joins, group-bys) in the OpenLineage facet.~~ (0.2, see section 5)
* ~~Cross-module call graphs for Python~~ (0.2, see section 6); JVM languages remain.
* ~~CloudFormation / Kubernetes CRDs / Airflow DAG task dependencies~~ (0.2, see section 8), plus Kafka Connect.
  ~~Glue / BigQuery table definitions as a schema provider~~ (0.2, see section 9: tables and views of Glue,
  BigQuery, Snowflake, Databricks and S3 Tables across Terraform, CloudFormation and Kubernetes, with a Terraform
  evaluator). ~~Step Functions state machines, AWS DMS tasks~~ (0.2, see section 10). ~~DAG factories~~ (0.2, see
  section 11). ~~Dagster / Prefect~~ (0.2, see section 12). ~~Terraform module instantiation~~ (0.2, see section
  13). ~~Dagster IO managers~~ (0.2, see section 14).
  Remaining: JVM cross-module calls.
* ~~Incremental scans with a content-hash cache.~~ (0.2, see section 7)
* ~~Column types, nullability, keys and descriptions; API and message payload fields.~~ (see section 16)
* ~~Readable entity and process names in Entitix.~~ (see section 17)
* ~~Columns of SQLAlchemy models; an API as one entity of its endpoints; only the data the code base uses in
  Entitix.~~ (see section 18)
* ~~The queries of an ORM (`session.query(User)`, `select(User)`) as reads of its tables; routes linked to the tables
  their handlers use; an API as an entity per resource.~~ (see section 19) ~~SQLModel models, mixins of other
  modules.~~ (see section 22) ~~Django models and their queries.~~ (see section 23) ~~Django routes.~~ (see section
  24) ~~Express routes.~~ (see section 25) Remaining: the ORMs of JavaScript (Prisma, Sequelize, TypeORM, Mongoose) and
  its calls across modules.

## 5. Schema-aware and indirect column lineage (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| [OpenLineage column lineage facet](https://openlineage.io/docs/spec/facets/dataset-facets/column_lineage_facet/) and its [1-2-0 JSON schema](https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json) (still the latest version) | `transformations[]` items are `{type, subtype, description, masking}`; `type` is `DIRECT` (`IDENTITY`, `TRANSFORMATION`, `AGGREGATION`) or `INDIRECT` (`JOIN`, `GROUP_BY`, `FILTER`, `SORT`, `WINDOW`, `CONDITIONAL`). The optional top-level `dataset` list holds lineage "that affects the whole dataset"; the docs call the per-field alternative "almost a cartesian product" and recommend `dataset`. `transformationType`/`transformationDescription` are deprecated. |
| [dbt catalog.json](https://docs.getdbt.com/reference/artifacts/catalog-json) (schema v1) | `nodes` and `sources` keyed by `unique_id`; `metadata` (`database`, `schema`, `name`) plus `columns` with `name`, `type`, `index`. The docs describe `columns` as a list while real artifacts key it by column name - both are accepted. |
| [dbt manifest.json](https://docs.getdbt.com/reference/artifacts/manifest-json) (v12 for dbt 1.8-1.11 / 2.0) | Documented columns from properties files; relation keys (`alias`, `relation_name`, `identifier`, `source_name`) are not listed in the docs and are read defensively. |
| [dbt model/source properties](https://docs.getdbt.com/reference/source-properties) | `models[].columns[].name`, `sources[].tables[]` with `identifier`; column lists are documentation and frequently partial. |

### Verified hands-on (sqlglot 30.40)

* `MappingSchema` requires uniform nesting (`SchemaError: Table prices must match the schema's nesting level`)
  - real repositories mix `t`, `db.t` and `catalog.db.t`. Padding every entry to depth three with a placeholder
  and passing it as `qualify(db=..., catalog=...)` works and keeps the query's own spelling.
* `lineage()` accepts a pre-built `scope`, so one `qualify` + `build_scope` can serve direct lineage, indirect
  lineage and output-column inference.
* `lineage()` includes `CASE` conditions and window keys as ordinary downstream columns (`pos <- side` came
  out as `AGGREGATION`) and never looks at `WHERE`/`JOIN`/`GROUP BY` - INDIRECT lineage must be computed.
* It qualifies only the occurrence it followed (`CASE WHEN t.qty > 0 THEN qty END`), and `qualify` leaves
  root-scope columns unqualified when a single source is selected: occurrence matching must accept
  unqualified names.
* `qualify` raises instead of guessing: correlated subqueries over unknown tables (`Cannot resolve 'v' due
  to missing source schemas`), `HAVING q` where `q` is both an alias and a column, and columns a *known* schema
  lacks (`Unknown column`). Previously such statements silently lost all column lineage.
* `Lag`, `Lead`, `FirstValue`, `LastValue`, `NthValue` (and `Rank`) subclass `AggFunc`.
* `JOIN ... USING` is rewritten to `ON` by `qualify`; `MERGE` exposes `whens[].{condition, then}` with
  `Update`/`Insert` branches; `UPDATE` exposes `expressions`, `from_`, `where`.

### ADR-8: A schema catalog built in a pre-pass
*Context:* `SELECT *` and unqualified columns in joins cannot be resolved without schemas, and dbt projects
are chains of `select *` models. *Decision:* Before extraction, `SchemaProvider`s collect relations (with a
trust ranking: warehouse catalog > declared > inferred > documented) and definitions (CTAS, views, dbt
models) whose output columns are inferred in dependency order. The immutable `SchemaCatalog` is shipped to
every worker. dbt artifacts are located through `dbt_project.yml` because `target/` is not scanned.
*Consequences:* One extra parse of SQL files and one `qualify` per derived relation (about 1 s for a 600-model
project); embedded SQL in application code does not contribute schemas.

### ADR-9: OpenLineage semantics for indirect lineage
*Decision:* Classify by syntactic position. Per output column: a source column is `CONDITIONAL`/`WINDOW` only
if *every* occurrence is a condition or window key (a value occurrence keeps it `DIRECT`). Dataset-wide
(`FILTER`, `JOIN`, `GROUP_BY`, `SORT`) dependencies are stored once per flow with an empty target column and
exported in the facet's `dataset` list, not repeated for every field. `COALESCE` arguments flow into the
value and stay `DIRECT` even though the spec mentions it under `CONDITIONAL`; navigation window functions are
`TRANSFORMATION`, not `AGGREGATION`.

### ADR-10: Degrade, never drop
sqlglot's refusal to guess is correct for an optimizer but wrong for lineage discovery. Qualification is
retried with increasingly lenient assumptions (innermost-scope resolution, no alias expansion, no schema),
and a column qualified with a table alias is taken as proof that the column exists.

## 6. Cross-module data-flow for Python (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| [PyCG: Practical Call Graph Generation in Python](https://arxiv.org/abs/2103.00587) (ICSE 2021) | Static, context-insensitive call graphs that follow modules, classes, closures and higher-order functions; the authors report ~99.2% precision and ~69.9% recall. Precision over recall is the right trade-off for lineage too: a wrong edge invents a pipeline, a missing one only weakens it. |
| [JARVIS](https://arxiv.org/abs/2305.05949) (2023) | Successor work reporting better precision, recall and speed than PyCG by being flow-sensitive and application-centred - analyse the project, not its dependencies. |
| [Pysa](https://engineering.fb.com/security/pysa/) and its [documentation](https://pyre-check.org/docs/pysa-basics/) | Taint analysis at Meta scale is summary-based: iterative rounds compute, per function, which return values carry source data and which parameters reach sinks; callers reuse the summaries instead of re-analysing callees. |
| [Compositional taint analysis for enforcing security policies at scale](https://cdn.amazon.science/fd/bf/599c58144464b061bda3ce078ae3/compositional-taint-analysis-for-enforcing-security-policies-at-scale.pdf) (Amazon) | Compositional (per-function summary) analysis is what makes taint tracking scale to large code bases and incremental runs. |
| [PyFlow](https://arxiv.org/abs/2608.07026) (2026) | Inter-procedural (IFDS-style) analysis framework for Python that caches function summaries - again: summaries are the unit of reuse. |

### ADR-11: Symbolic summaries per module, linked after extraction
*Context:* quant code bases concentrate I/O in shared helpers (`lake.save(df, path)`, `db.load(table)`), so
per-file analysis reports `dynamic://` datasets where the real names are one import away. A whole-program
analysis would break per-file parallelism and the planned content-hash cache. *Decision:* Keep files
independent. Each Python module exports a `ModuleLinkage`: function summaries whose unknowns stay symbolic
(`ParamRef`, `CallRef` for calls into other project modules, `AccessRef` for parameterised reads), calls into
project code with their argument taint and string values, and parameterised accesses (`TemplateAccess`: the
dataset name is a parameter or a template over parameters, including SQL statements). After extraction the
`CrossModuleLinker` computes effective summaries callees-first over the strongly connected components of the
project call graph (bounded worklist fixpoint inside recursive components) and instantiates them at call
sites; what becomes concrete is emitted there, what still depends on the caller's parameters is lifted into
the caller's summary. Calls inside one module are linked the same way, so `run("2024-01-02")` also
materialises `f"{DATA_DIR}/curated/prices/{day}.parquet"` in its own file. *Consequences:* +5-10% scan time on 200-file packages (only summaries that can matter
are exported: a result derived solely from parameters adds nothing, since call results already carry their
arguments' taint); a 1500-module call chain links in about 40 ms. Per-file results now depend on the module
index, whose `fingerprint` must be part of a future cache key.

### ADR-12: Resolve imports against the repository, refuse to guess
*Decision:* A `ModuleIndex` maps every Python file to its dotted name and all its suffixes (repositories rarely
declare their import root: `src/` layouts, monorepos, scripts importing siblings). Imports resolve exactly,
then to a unique suffix, then to the candidate closest to the importer; equally close candidates resolve to
nothing. Relative imports are resolved in the frontend; re-exports (`pkg/__init__.py`) are followed through
each module's import table. Only calls whose callee is an imported name or a tracked instance are linked, so
a local variable that shadows a module name cannot create an edge.

### ADR-13: Attribute linked findings to the call site
*Decision:* An access or flow that becomes concrete at a call site belongs to the caller's job and location
(the code that names the dataset), keeps the detector of the original access and records `via` (the function
holding the access) and `linked: true`. Flows found by composition use the detector `dataflow.linked`
and are capped at medium confidence (0.6). When a call site passes a value unknown statically, the templated
dataset from the callee (`warehouse://{table}`) stands in, but bare `dynamic://` placeholders never do.

## 7. Incremental scans (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| [Build Systems a la Carte](https://www.microsoft.com/en-us/research/uploads/prod/2018/03/build-systems-a-la-carte.pdf) (ICFP 2018), its [JFP extension](https://www.microsoft.com/en-us/research/uploads/prod/2020/04/build-systems-jfp.pdf) and the [`build` library](https://hackage.haskell.org/package/build-1.1/docs/Build-Trace.html) | Build systems differ in how they decide that a result is up to date. *Verifying traces* (Shake, Ninja) store the hashes of the inputs a result was computed from and compare them with today's; *constructive traces* (Bazel, Cloud Shake) can also restore results from a shared store. Early cutoff stops invalidation at a recomputed value that did not change. |
| [rust-analyzer: Durable Incrementality](https://rust-analyzer.github.io/blog/2023/07/24/durable-incrementality.html) and [Salsa](https://docs.rs/salsa/=0.28.1/) | Salsa's red-green algorithm re-validates memoised queries against the revisions of their dependencies and *backdates* results that recompute to the same value. *Durability* marks rarely changing inputs (the standard library there, table schemas here) so that edits to volatile inputs skip their validation. |
| [Ruff's cache](https://docs.rs/ruff_cache/latest/) | A linter's per-file cache key combines tool version, file path and settings; mtime is metadata. Tools inspired by it ([rumdl](https://docs.rs/crate/rumdl/0.1.77/source/src/cache.rs)) key on content hash + configuration hash + rules hash + version. |

### ADR-14: Per-file results with verifying dependency traces
*Context:* extraction is a pure function of a file and two repository-wide facts (schema catalog, module
index). Folding the facts' fingerprints into every key would invalidate the whole repository whenever one
table or module changes. *Decision:* key each result by content and scan context, and attach a verifying
trace of the facts consulted, recorded through proxies (`TracedCatalog`, `TracedModules`) at the only two
places analysis reads them (`SchemaLookup.lookup`, `ModuleResolver.resolve_callee`). Before reuse the trace's
queries are re-asked of today's facts. *Consequences:* precise invalidation (a DDL change on a 750-file
repository re-extracted 31 files - the DDL and the 30 models built on that table - and produced a graph
identical to a fresh scan); every new dependency of extraction on repository-wide state must go through a
traced interface - analysis must not memoise across files, or traces would be incomplete.

### ADR-15: The schema catalog is a durable, whole-repository fact
*Decision:* the pre-pass result is cached as one value keyed by what the schema providers read (scanned files
they claim, explicit schema files, and size + mtime of external inputs that providers declare through
`SchemaProvider.inputs`). The four most recent versions are kept (LRU). *Consequences:* code-only edits skip the
pre-pass entirely; any SQL / dbt change recomputes it (about 1 s for 600 models) - the per-file traces then
limit re-extraction to the files whose lookups changed.

### ADR-16: SQLite store, safe codec, the cache never fails a scan
*Decision:* one SQLite database per repository in the per-user cache directory (`--cache-dir` for CI caches),
a layout version in `PRAGMA user_version`, payloads as compressed tagged JSON through a codec that only
instantiates whitelisted value objects. Unpickling would execute code from a directory CI restores or users
share. Corrupt or locked databases degrade to a scan without the cache. Linking and graph building always
run in full (milliseconds), which keeps cached results free of cross-file content.

## 8. Infrastructure manifests, Kafka Connect and Airflow tasks (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| Airflow OpenLineage provider: [macros](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/2.21.0/macros.html), [utils](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/2.10.0/_modules/airflow/providers/openlineage/utils/utils.html), [developer guide](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/2.1.0/guides/developer.html), [manual inlets / outlets](https://openlineage.io/docs/integrations/airflow/manual) | A task's OpenLineage job is named `<dag_id>.<task_id>` (task-group prefix included), the DAG run is its parent job; `inlets` / `outlets` (assets, `File`, `Table`) are reported when an operator has no extractor. |
| Airflow [assets](https://airflow.apache.org/docs/apache-airflow/3.1.2/authoring-and-scheduling/assets.html), [asset scheduling](https://airflow.apache.org/docs/apache-airflow/3.0.0/authoring-and-scheduling/asset-scheduling.html), Astronomer on [`@asset`](https://www.astronomer.io/docs/learn/airflow-3/airflow-asset-decorator) and [datasets](https://www.astronomer.io/docs/learn/airflow-3/airflow-datasets) | `Dataset` became `Asset` in Airflow 3 (`uri`, `name`); `schedule=[...]` accepts lists and `|` / `&` expressions; `@asset` defines a DAG with one task that updates the asset. |
| OpenLineage [job hierarchy](https://openlineage.io/docs/spec/job-hierarchy), [ParentRunFacet 1-1-0](https://openlineage.io/spec/facets/1-1-0/ParentRunFacet.json), [JobDependenciesRunFacet 1-0-1](https://openlineage.io/spec/facets/1-0-1/JobDependenciesRunFacet.json) | `run.facets.parent` holds `run.runId` and `job.{namespace,name}` of the parent; `jobDependencies` lists `upstream` / `downstream` jobs with `dependency_type` and `sequence_trigger_rule` (`FINISH_TO_START`). |
| Kafka Connect lineage in [DataHub](https://docs.datahub.com/docs/generated/ingestion/sources/kafka-connect) ([lineage notes](https://docs.datahub.com/docs/metadata-ingestion/kafka_connect_lineage)) and [OpenMetadata](https://docs.open-metadata.org/latest/connectors/pipeline/kafkaconnect) | Catalogs derive connector lineage from configuration alone: source table -> topic via the connector's naming strategy, topic -> sink table / bucket / index; transforms other than the routing SMTs make lineage uncertain. |
| Debezium [PostgreSQL](https://docs.confluent.io/kafka-connectors/debezium-postgres-source/current/postgres_source_connector_config.html) and [SQL Server](https://docs.confluent.io/kafka-connectors/debezium-sqlserver-source/current/sqlserver_source_connector_config.html) connectors, [DBZ-7460](https://issues.redhat.com/browse/DBZ-7460) | Topics are `<topic.prefix>.<schema>.<table>`; SQL Server adds the database (`<prefix>.<db>.<schema>.<table>`). Include lists are regular expressions - only literal entries name tables. |
| Strimzi [`KafkaConnector` spec](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html/streams_for_apache_kafka_api_reference/type-kafkaconnectorspec-reference), [topic names](https://docs.redhat.com/zh-cn/documentation/red_hat_streams_for_apache_kafka/2.7/html/deploying_and_managing_streams_for_apache_kafka_on_openshift/con-operator-topic-names-str), [Cloudera operator](https://docs.cloudera.com/csm-operator/1.7/kafka-connect-operations/topics/csm-op-connect-configuring-connectors.html) | `spec.class` + `spec.config` is a connector configuration; `KafkaTopic.spec.topicName` overrides `metadata.name`. |
| CloudFormation [`Ref`](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/intrinsic-function-reference-ref.html), [SNS topic](https://docs.amazonaws.cn/en_us/AWSCloudFormation/latest/TemplateReference/aws-resource-sns-topic.html), [SQS subscription](https://repost.aws/knowledge-center/sqs-sns-subscribe-cloudformation), Firehose [delivery stream](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-kinesisfirehose-deliverystream.html) and [extended S3 destination](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-properties-kinesisfirehose-deliverystream-extendeds3destinationconfiguration.html) | `Ref` returns a resource's physical name (or URL / ARN, depending on the type); unnamed resources get generated names, so the logical id is the only stable identity. Firehose prefixes may contain `!{...}` expressions - the static part names the S3 location. |
| Config Connector [resource ids](https://docs.cloud.google.com/config-connector/docs/how-to/managing-resources-with-resource-ids) and [references](https://docs.cloud.google.com/config-connector/docs/how-to/creating-resource-references); Crossplane [managed resources](https://docs.crossplane.io/v2.0/get-started/get-started-with-managed-resources) and [Upbound S3 `Bucket`](https://marketplace.upbound.io/providers/upbound/provider-aws/v1.3.0/resources/s3.aws.upbound.io/Bucket/v1beta1); [ACK](https://docs.aws.amazon.com/eks/latest/userguide/ack.html) ([adoption](https://aws-controllers-k8s.github.io/docs/guides/adoption)) | The cloud name is `spec.resourceID` (Config Connector), the `crossplane.io/external-name` annotation (Crossplane) or `spec.name` (ACK), each defaulting to `metadata.name`; references are `spec.<x>Ref.{name, external}`. |

### ADR-17: Document interpreters return what they did not consume
*Context:* configuration documents were analysed generically (URIs, `table:` keys), which misses structure
(a Firehose delivery stream *moves* data) and produced noise (`!GetAtt` tags failed to load). *Decision:* a
Strategy list of interpreters inside `ConfigFileExtractor`; the first that matches a document records its
findings and returns `Part`s - the remainder, optionally scoped to a unit - for the generic analysis.
Resource types, operators and connector classes are rows of dispatch tables. *Consequences:* unknown
resources degrade to the previous behaviour instead of disappearing; a new resource type is usually one row.

### ADR-18: One naming function for cloud datasets
*Decision:* `domain/cloud.py` maps `(system, name, kind)` and ARNs / SQS URLs to dataset ids; Terraform,
CloudFormation, Kubernetes and the URI resolver all use it. Relational tables moved by connectors use the SQL
namespace (`warehouse`) so CDC and sink lineage meet SQL lineage. *Consequences:* the same queue declared in
Terraform, referenced by ARN in a Lambda environment variable and consumed in Python is one node.

### ADR-19: Co-occurrence inference per unit
*Decision:* accesses carry `attributes["unit"]` (logical id, connector, Kubernetes object); the graph builder
pairs unexplained writes only with reads of the same `(job, unit)`. *Consequences:* without units, a small
template paired unrelated resources (7 inferred flows, 1 real, on a sample infrastructure set) and a large one
exceeded the inference size guard and lost even its real flow; with units both infer exactly the real Lambda
copy. The size guard now applies per unit. Code files have no unit and behave as before.

### ADR-20: Airflow tasks are jobs, attributed by source span
*Decision:* follow the provider's naming (`<dag_id>.<task_id>`) and give `Job` three non-identity fields:
`path`, `parent`, `upstream`. Findings are moved to the innermost task span containing their line (operator
call, `python_callable`, `@task` body); code outside any task stays with the file. The OpenLineage exporter
emits `parent` and `jobDependencies` facets, the `DAG` / `TASK` job types of the Airflow integration and an
event for every DAG, even one without inputs or outputs of its own; run ids stay `uuid5(namespace::name)`, so a
task's parent run id equals its DAG's run id. *Consequences:* static lineage matches the jobs Airflow reports at runtime; a helper
shared by two tasks is attributed to the file, not guessed. Dependencies through `>>` evaluate like Python
(the expression's value is its right operand); task groups expand to their first / last tasks.

### ADR-21: IAM grants are references, not data movement
*Decision:* IAM policies, SAM policy templates and Lambda permissions produce `reference` accesses with the
granted permission and principal as attributes (medium confidence), never reads or writes. *Consequences:*
the inventory shows which function may touch which table, while flows stay limited to observed movement.

## 9. Tables and views declared as infrastructure (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| [HCL native syntax specification](https://github.com/hashicorp/hcl/blob/main/hclsyntax/spec.md) | Identifiers may contain `-`; newlines end attributes but separate tuple / object elements and are ignored inside parentheses and brackets; operator precedence `* / %` > `+ -` > comparisons > `== !=` > `&&` > `\|\|` > `?:`; a template that is a single interpolation evaluates to the raw value; `$${` / `%%{` escapes; `<<-` heredocs strip the common indentation. |
| [python-hcl2](https://pypi.org/project/python-hcl2/) (8.1.1) | Maintained Lark-based parser, but it returns expressions as `"${...}"` strings, so `jsonencode([...])` schemas, references and heredoc SQL would need a second parser - a small tolerant parser and evaluator of our own was the simpler dependency-free option. |
| CloudFormation [`AWS::Glue::Table` TableInput](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-properties-glue-table-tableinput.html), Glue API [`TableInput`](https://docs.aws.amazon.com/glue/latest/webapi/API_TableInput.html) | Columns live in `StorageDescriptor.Columns`, partition columns in `PartitionKeys`; views carry `TableType: VIRTUAL_VIEW` with `ViewOriginalText` / `ViewExpandedText`. |
| Athena views in Glue ([classmethod](https://dev.classmethod.jp/articles/athena-view-query), [gist](https://gist.github.com/ecmonsen/e1e3e6906def081a5fbf43ad3a653171), [Glue ViewRepresentation](https://docs.aws.amazon.com/glue/latest/webapi/API_ViewRepresentation.html)) | Athena stores a view as `/* Presto View: <base64 JSON> */`; the JSON holds `originalSql` and the view's `columns` - both a schema and lineage. |
| [`AWS::S3Tables::Table` IcebergSchema](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-properties-s3tables-table-icebergschema.html) | `IcebergMetadata.IcebergSchema.SchemaFieldList` lists `Name` / `Type` / `Required`. |
| Terraform `google_bigquery_table` ([provider docs](https://third-party-mirror.googlesource.com/terraform-provider-google-beta/+/7018e2f3f116fdacfd66c03551fbf0c3db62170a/v5.18.0/website/docs/r/bigquery_table.html.markdown)), [BigQuery tables resource](https://docs.cloud.google.com/bigquery/docs/reference/v2/tables) | The schema is a JSON string (inline, `jsonencode`, `file()`); `view` and `materialized_view` blocks hold SQL (`use_legacy_sql` defaults to true for views); `external_data_configuration.source_uris` names the backing files. |
| Config Connector [`BigQueryTable`](https://docs.cloud.google.com/config-connector/docs/reference/resource-docs/bigquery/bigquerytable) | `spec.schema` (JSON string), `spec.view.query`, `spec.datasetRef.external` (`projects/p/datasets/d`) and `spec.resourceID`. |
| Terraform [`google_bigquery_data_transfer_config`](https://third-party-mirror.googlesource.com/terraform-provider-google-beta/+/b9c4dd45f637f009e6ebbee053c562b25e63e4f7/v6.2.0/website/docs/r/bigquery_data_transfer_config.html.markdown), [scheduled query sample](https://docs.cloud.google.com/bigquery/docs/samples/bigquerydatatransfer-create-scheduled-query) | A scheduled query is `data_source_id = "scheduled_query"` with `params.query` and `params.destination_table_name_template` (`{run_date}` placeholders) in `destination_dataset_id`. |

### ADR-22: A tolerant HCL parser and a total evaluator, per Terraform module
*Context:* the Terraform extractor matched `key = "value"` lines with regular expressions, so references
(`dataset_id = google_bigquery_dataset.mart.dataset_id`), heredocs, `jsonencode` and nested blocks were lost -
names silently fell back to the resource label. *Decision:* parse HCL into a syntax tree (never raising) and
evaluate it per module: a directory's `.tf` files plus auto-loaded `tfvars`, references across files,
`for_each` / `count`, `dynamic` blocks and ~60 built-in functions; unknowns are values that render as
`{label}`. The module index is a third repository fact next to the schema catalog and the module index,
traced by the cache per symbol, file and directory listing, and evaluated lazily per process. *Consequences:*
names are evaluated or visibly unresolved (`bigquery://{var.id}`), never guessed; the index costs nothing for
modules no extractor asks about (Cloud Foundation Fabric, 2,958 files, scans as fast as before while the
parser handles 60-100k lines/s); module calls were instantiated later (ADR-30).

### ADR-23: One table model for infrastructure, two consumers
*Decision:* `analysis/iac/tables.py` reads a `TableDefinition` (system, name, columns, view SQL and dialect,
external locations) from each supported declaration; `InfrastructureSchemaProvider` turns it into catalog
entries (columns as *declared*, views as definitions resolved with the rest of the catalog), the extractors into
lineage (the view's query writes the view, locations flow into the table). Every schema provider that supports
a file now reads it, since one YAML file may hold dbt properties and a CloudFormation table. *Consequences:* a
format is described once; `SELECT *` over a BigQuery view declared in Terraform expands through the
`jsonencode` schema of the table below it.

### ADR-24: Derived relations are mapped as `CREATE VIEW`
*Decision:* SQL that defines a relation - a view, a materialized view, a dynamic table, a job's or scheduled
query's destination - is mapped as `CREATE VIEW <name> AS <query>` when it is a plain query, as written
otherwise; SQL carries its engine's dialect (`SqlContext.dialect`, defaulting from the system). *Consequences:*
infrastructure SQL gets the same table and column lineage as SQL files, with line numbers pointing into the
heredoc; legacy BigQuery references are rewritten before parsing.

### ADR-25: Canonical names for tables of query engines
*Decision:* `domain.cloud.engine_table` is the one place that spells a table of Glue, BigQuery, Snowflake,
Databricks or Redshift: lower case, and BigQuery as `dataset.table` (the project - a variable, the default
project, `project:` in legacy SQL - is dropped, as ADR-18 already did for Terraform). `DatasetResolver.table`
and `cloud_dataset` both use it. *Consequences:* Python that queries `` `my-project.mart.trades` `` through a
BigQuery client, the Terraform view that reads it and the Config Connector table that declares it are one
node; two projects with equally named datasets would merge (accepted: rare inside one repository).

## 10. Step Functions and DMS (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| [Optimized integrations](https://docs.aws.amazon.com/step-functions/latest/dg/integrate-optimized.html): [Athena](https://docs.aws.amazon.com/step-functions/latest/dg/connect-athena.html), [Glue](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html), [DynamoDB](https://docs.aws.amazon.com/step-functions/latest/dg/connect-ddb.html); [AWS SDK integrations](https://docs.aws.amazon.com/step-functions/latest/dg/supported-services-awssdk.html) | A task's `Resource` is `arn:aws:states:::<service>:<action>[.sync \| .waitForTaskToken]` or `arn:aws:states:::aws-sdk:<service>:<action>`; arguments keep the API's PascalCase names (`QueryString`, `TableName`, `Bucket`, `Key`). |
| [ItemReader](https://docs.aws.amazon.com/step-functions/latest/dg/input-output-itemreader.html), [ResultWriter](https://docs.aws.amazon.com/step-functions/latest/dg/input-output-resultwriter.html), [Distributed Map over S3 prefixes](https://aws.amazon.com/blogs/compute/processing-amazon-s3-objects-at-scale-with-aws-step-functions-distributed-map-s3-prefix) | A Distributed Map reads items through `s3:getObject` / `s3:listObjectsV2` (`Bucket`, `Key` / `Prefix`) and exports results with `s3:putObject` (`Bucket`, `Prefix`). |
| [JSONata in Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/transforming-data.html) | `QueryLanguage: JSONata` replaces `Parameters` with `Arguments`; expressions are whole strings `{% ... %}`; JSONPath marks run-time values with a `.$` key suffix. |
| CloudFormation [`AWS::StepFunctions::StateMachine`](https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-stepfunctions-statemachine.html), SAM [`AWS::Serverless::StateMachine`](https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/sam-resource-statemachine.html) | `Definition` (object), `DefinitionString` or `DefinitionS3Location` / SAM `DefinitionUri` (a local file at package time); `DefinitionSubstitutions` fills `${Name}` placeholders. |
| DMS [table mappings](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Tasks.CustomizingTasks.TableMapping.SelectionTransformation.html), [transformation rules](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Tasks.CustomizingTasks.TableMapping.SelectionTransformation.Transformations.html) | `selection` rules include / exclude `object-locator`s (`%` wildcards); `transformation` rules rename schemas and tables; for one object the lowest `rule-id` applies. |
| DMS [S3 target](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Target.S3.html), [S3Settings](https://docs.aws.amazon.com/dms/latest/APIReference/API_S3Settings.html) | Full-load and CDC files of a table land in `<bucket>/<BucketFolder>/<schema>/<table>/`. |

### ADR-26: State machines are DAGs of task jobs
*Decision:* model a state machine like an Airflow DAG (ADR-20): a parent job per machine, a job per `Task` state
(and per Distributed `Map` doing S3 I/O itself) named `<state machine>.<state>`, upstream = the nearest task
states before it, found by walking transitions backwards through non-task states and into / out of `Parallel`
branches and `Map` iterators. Findings are attributed through `Findings.job`; integrations are a table keyed by
`(service, action)`. A definition with `${...}` placeholders is consumed silently and analysed where it is
deployed, with its substitutions. *Consequences:* the OpenLineage export carries `parent` and `jobDependencies`
for Step Functions too; a SAM application's ASL file is reported once, with real resource names; Lambda tasks
contribute ordering but no datasets.

### ADR-27: DMS replications as table-level flows, named like the target writes them
*Decision:* one endpoint model for CloudFormation and Terraform (keys normalised); literal selections become
flows from the source table (SQL namespace, as for CDC connectors - ADR-18) to the target's location after
transformation rules; wildcard selections become one medium-confidence flow between the endpoints' containers.
*Consequences:* CDC into a lake joins the SQL lineage of the tables replicated; a same-name relational migration
is a copy onto itself under this identity model and produces no flow (the endpoints remain as references).

## 11. Airflow DAG factories (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| Airflow [DAGs](https://airflow.apache.org/docs/apache-airflow/2.10.2/core-concepts/dags.html) (dynamic DAGs) | A DAG file may create any number of DAGs, in loops or factory functions; Airflow registers every DAG object reachable from the module's globals (`globals()[dag_id] = dag`). |
| [dag-factory](https://github.com/astronomer/dag-factory): [configuring workflows](https://astronomer.github.io/dag-factory/dev/configuration/configuring_workflows), Astronomer's [guide](https://www.astronomer.io/docs/learn/dag-factory) | Each top-level YAML key is a DAG id (`default` holds shared settings); tasks are a list with `task_id` (1.x, recommended) or a mapping keyed by task id (0.x); `operator` is an import path and every other key an operator argument; `dependencies` and `task_group_name` define the graph. |

### ADR-28: Unroll DAG factories with a small evaluator, analyse YAML tasks as calls
*Decision:* the Airflow parser evaluates names bound by `for` loops and factory parameters (plus module
constants) with a small, total evaluator - literals, f-strings, `+`, `%`, `.format`, subscripts, `.items()` - and
collects DAG definitions recursively (depth 3, 64 iterations); unrolled DAGs share source spans, so a finding in a
shared callable belongs to every task that runs it. dag-factory tasks become a synthetic `CallSite` of their
operator class with the YAML keys as keyword arguments, analysed by the same rule engine as Python code.
*Consequences:* config-driven DAG generation with literal inputs gets the same task jobs Airflow creates; a new
operator rule serves Python and YAML DAGs alike. Values not known statically (files read at import time) leave the
DAG out rather than inventing ids.

## 12. Dagster and Prefect (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| Dagster [assets API](https://docs.dagster.io/api/python-api/assets), [`AssetIn`](https://docs.dagster.io/_modules/dagster/_core/definitions/asset_in), [multi-assets](https://docs.dagster.io/concepts/assets/multi-assets) | An asset's key is `key`, or `key_prefix` + the function name; parameters are explicit dependencies (the asset named like the parameter, or the `AssetIn` it maps to), `deps` implicit ones (asset definitions, specs, keys); `@multi_asset` produces every key of `outs` / `specs`. |
| [openlineage-dagster](https://pypi.org/project/openlineage-dagster), [dagster-openlineage](https://pypi.org/project/dagster-openlineage/) | The integrations emit runs from Dagster's event log with the repository (older) or a flat `dagster` namespace (newer); neither documents a static job naming to match, so assets are named by group and key as Dagster's UI shows them. |
| Prefect [concurrent work](https://docs.prefect.io/v3/how-to-guides/workflows/run-work-concurrently), [upstream dependencies](https://docs.prefect.io/guides/specifying-upstream-dependencies) | Task order comes from futures passed as arguments and `wait_for=[...]`, for direct calls, `.submit()` and `.map()`. |

### ADR-29: One workflow model for Airflow, Dagster and Prefect
*Decision:* the framework-neutral part of the Airflow support - `Dag` / `Task` / `AssetRef`, attribution by
source span, declared assets - moves to `analysis/code/orchestration.py`, with the framework recorded on the DAG
(detectors `dagster.outlet` ...) and an optional dataset namespace on asset references. Dagster assets are tasks
of their group writing `dagster://<key>` and reading their upstream assets; Dagster op jobs and Prefect flows order
their tasks with one helper, `passed_results`, that follows results through arguments, variables and `wait_for`.
*Consequences:* a framework is a parser of a few dozen lines; asset dependencies become lineage edges between
logical datasets, and code inside an asset / op / task joins them through co-occurrence within the job.

## 13. Terraform module calls (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| Trivy [`FindRootModules`](https://github.com/aquasecurity/trivy/blob/main/pkg/iac/scanners/terraform/parser/modules.go), [evaluator](https://github.com/aquasecurity/trivy/blob/main/pkg/iac/scanners/terraform/parser/evaluator.go) | Root modules are the directories no other directory calls: a graph of `module` blocks whose literal `source` starts with `.`, roots have no incoming edge. A child module's variables are the call's attribute values, else the default, converted to the declared type; its outputs are set as `module.<name>` in the caller. |
| Terraform [resource addressing](https://developer.hashicorp.com/terraform/cli/state/resource-addressing) | A module path is `module.foo[0].module.bar["a"]`; a resource address is the module path followed by the resource and its instance key. |
| Terraform [variable block](https://developer.hashicorp.com/terraform/language/block/variable), [1.3 optional attributes](https://hashicorp.com/blog/terraform-1-3-improves-extensibility-and-maintainability-of-terraform-modules) | `optional(type, default)` fills absent or null object attributes, at any nesting level; `nullable = false` turns a passed `null` into the default; `tfvars` set root module variables only. Local module sources begin with `./` or `../`. |

Measured on the repositories of section 9 (12 workers): terraform-aws-rds went from 1 dataset
(`database://{var.identifier}`) to 17 named by engine (`postgres://complete-postgresql`), the S3 Tables of
terraform-aws-s3-bucket from `s3tables://{each.value.namespace}.{coalesce}` to `example_namespace.table1..3`,
cloudposse/terraform-aws-glue gained its two flows; terraform-google-bigquery is unchanged (its examples use
registry sources). Cloud Foundation Fabric instantiates 42 module directories 127 times; `gs://{var.name}/`
became four buckets such as `gs://{var.prefix}-anonymized-data/`. A first version that enumerated each root
module's whole call tree doubled Fabric's scan time (2.4 s to 4.8 s), every worker evaluating most modules;
enumerating only the calls on paths to the directory asked about brought it to 2.8-3.1 s, the cost of the 85
additional module evaluations.

### ADR-30: Module instances, as Terraform evaluates them
*Context:* a reusable module names its resources from variables (`bucket = "raw-${var.env}"`), so evaluated per
directory it only yields templates, while the repository says what is deployed: `envs/prod` calls it with
`env = "prod"`. *Decision:* the Terraform index keeps the call graph of local sources (built from the files that
mention a `module` block). A directory with callers is a child module whose instances are the call instances
reaching it from root modules (`for_each` / `count` of every call on the way, a prefix of the address); other
directories, and those reachable only through cycles, are root modules. Symbols are keyed by instance: a
variable is the call's argument evaluated in the caller (`tfvars` only for root modules), else the default,
converted to the type (`optional()` defaults, `nullable`); `module.<name>` is the object of the child's outputs,
keyed or listed like the call. An argument that is unknown keeps the child's name (`{var.id}`, not the
caller's `{each.key}`): it is read in the module's code. In a called instance, a `for_each` / `count` known to
be empty creates nothing - the caller decided. Extractors and the schema provider evaluate a child module's
files once per instance (the provider is `prepare`d with the scan's files to see the callers); findings carry
the absolute address and the root module, and their unit is both. The cache traces the instances of the
directory a file asks about, so a new call elsewhere re-extracts exactly the modules it instantiates; files
without resources (variables, outputs, calls) never ask. *Consequences:* child modules name concrete
datasets per environment; a module scanned on its own still shows its templates; registry and git modules
stay unknown (`{module.vpc.vpc_id}`); a module directory has at most 64 instances.

### ADR-31: Unknown feature flags are taken as enabled
*Context:* modules guard resources and outputs with flags (`local.enabled ? aws_glue_catalog_database.this[0].name
: ""`) that come from registry modules or required variables, so the values every other module receives were
unknown, rendered `{expr}`. *Decision:* a conditional whose condition is unknown evaluates to its branches when
they agree, to the non-empty one when the other is empty (`""`, `null`, `[]`, `{}`), else to an unknown named
after the condition's first operand (`{var.prefix}`, not `{expr}`). *Consequences:* consistent with an unknown
`count`, which already declares one instance: the scanner reports what the configuration can deploy, and a
placeholder names the variable a reader would look up.

## 14. Dagster IO managers (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| Dagster [IO managers](https://docs.dagster.io/guides/build/io-managers/), `Definitions` and `DEFAULT_IO_MANAGER_KEY` (dagster 1.13.34) | The value an asset returns is handed to the resource its `io_manager_key` names (`io_manager` by default) among the resources of its code location (`Definitions(resources=...)`, `with_resources`); downstream assets load it from there when they take it as a parameter, `deps` load nothing. `io_manager_def=` binds one inline, `SourceAsset(io_manager_key=...)` loads an external asset through one. |
| `UPathIOManager` (`_core/storage/upath_io_manager.py`), `FilesystemIOManager` | An asset is stored at `<base path>/<asset key parts>` plus the manager's `extension`; the filesystem base is `base_dir`, else `$DAGSTER_HOME/storage` - a property of the instance, not of the code. |
| `DbIOManager._get_table_slice` (`_core/storage/db_io_manager.py`) | The table is `key[-1]`; the schema is, in order, the output metadata `schema`, the manager's `schema` configuration, `key[-2]`, `public`. Snowflake, BigQuery (`project`, `dataset` as the schema), DuckDB, Delta Lake (`<root_uri>/<schema>/<table>`) and Iceberg (`name`, `namespace`) all build on it. |
| dagster-aws, dagster-gcp, dagster-azure 0.29.34 | `s3://<s3_bucket>/<s3_prefix>/<key>`, `gs://<gcs_bucket>/<gcs_prefix>/<key>`, `abfss://<file system>@<account>.dfs.core.windows.net/<adls2_prefix>/<key>`, every prefix defaulting to `dagster`; function-style resources (`s3_pickle_io_manager.configured({...})`) take the same fields. |
| dagster-polars 0.27.12, dagster-iceberg 0.3.14 | Polars managers are `UPathIOManager`s with `.parquet` / `.delta` extensions; Iceberg managers are `DbIOManager`s over a catalog. |
| `execute_step.py`, `decorator_assets_definition_builder.py`, `UPathIOManager.handle_output` | Outputs of type `Nothing` (multi-asset `specs`, `deps`), `MaterializeResult` / `AssetCheckResult` and assets annotated `-> None` never reach an IO manager. |
| [examples/development_to_production](https://github.com/dagster-io/dagster/tree/master/examples/development_to_production), [project_fully_featured](https://github.com/dagster-io/dagster/tree/master/examples/project_fully_featured) | Resources are chosen per deployment from a dictionary keyed by `os.getenv("DAGSTER_DEPLOYMENT", "local")` - the documented pattern for moving from development to production. |

Measured on the 40 example projects of dagster-io/dagster (commit 3460fd1, `docs_snippets` excluded): the index
takes 0-12 ms per project and 60-100 ms for the 273 files of `docs_projects`, where 132 files mention Dagster - a
first version walked every syntax tree for `Definitions` calls (150 ms); only files naming `Definitions` /
`with_resources` are walked now. Scanned as one repository (1,924 files, 1,135 mentioning Dagster) the index took
0.80 s, which a warm cache scan paid in full (0.55 s became 1.36 s): ranking the bindings once per module instead
of once per asset, parsing on demand the files that neither define assets nor bind resources, and caching the
index like the schema catalog brought it to 0.45 s and the warm scan back to 0.57 s. Parsing is what remains. Where Dagster's own IO managers are
configured, assets are resolved: `assets_smoke_test` 5/5 (Snowflake), `assets_dbt_python` 4/4 (DuckDB,
filesystem), `development_to_production` 3/3 in three deployments (`snowflake://production.hacker_news.comments`,
`staging...`, `local.${dev_snowflake_schema}...`), `project_analytics` 4/5 (BigQuery in `PROD`, DuckDB in
`LOCAL`), `assets_dynamic_partitions` 3/5 (`build_duckdb_io_manager`), `with_openai` 2/3 (S3). Elsewhere assets stay
logical because their IO managers are the project's own (`ConfigurableIOManager` subclasses writing CSV, Parquet or
Postgres), built by factory functions, from W&B, or not configured. Two projects name their own classes like
Dagster's - `project_fully_featured` a `SnowflakeIOManager`, `project_multi_tenant` a `DuckDBPandasIOManager` -
and a first version matching callees by name took them for the integrations (8/9 assets "resolved" in
`project_fully_featured`, five by coincidence of naming); callees are now looked up through the project's
definitions and imports first (3/9, the S3 pickles).

### ADR-32: An asset is one dataset, named where its IO manager stores it
*Context:* `dagster://<key>` connects assets to each other, but not to the dbt models, notebooks and SQL that read
the same tables and files, and where an asset is stored is decided by resources bound in another file
(`definitions.py`, `defs/resources.py`). *Decision:* a repository fact, `DagsterIndex`, built in the pre-pass from
the Python files mentioning `dagster`, evaluates the resources of every `Definitions` / `with_resources` with a
small total evaluator (module constants, names and attributes of project modules read on demand, `EnvVar` /
`os.getenv` - the default names the value, as in the Python frontend - `.configured`, `**` merges, keyword
unpacking) and resolves every asset output it can: a value handed to an IO manager (not `-> None`,
`MaterializeResult` or a `Nothing` spec) whose resource is one of Dagster's IO managers, or a project subclass of
one (its own `extension` included). Callees are looked up where Python finds them - a project class names storage
as its nearest known base does, or not at all. Extraction asks the index per `(key, path)` (the definition closest
to the file when a key is defined twice) and replaces the logical references of outlets, inlets and `deps` with the
stored datasets, recording `asset_key`, `io_manager` and `io_manager_key`; the cache traces the answers and keeps
the index while no Python file changes. The implicit default IO manager is not assumed. *Consequences:* Dagster assets join the rest of the lineage by their
physical names; a change of resources re-extracts only the files naming the assets it moves; IO managers with
their own `handle_output`, resources built by functions or run config, op outputs and partitions stay logical.

### ADR-33: Code locations by directory and imports, deployments as variants
*Context:* nothing in the code says which `Definitions` governs an asset - `workspace.yaml` and `[tool.dagster]`
are optional, components load whole folders, tests build `Definitions` of their own - and resources are often
selected by the environment, so one asset is stored in a different place per deployment. *Decision:* a file binding
resources covers its directory and the project modules it imports; for each resource key an asset takes the
nearest binding (an importing file first, then the deepest directory above it); test files bind nothing. A
dictionary selected by a value the environment sets yields every entry, labelled by its key (`prod`, `local`);
the storage of an asset records the labels it holds in (`AssetStorage.variants`, attribute `deployment`), and a
task's input flows into an output only when their labels meet or come from unrelated choices. Conditionals yield
both branches unlabelled. *Consequences:* the documented development-to-production pattern gives one lineage per
deployment without cross-deployment edges (`s3://dev-lake/...` never feeds `snowflake://analytics...`); a
configuration with environment-dependent conditionals may still pair branches that never run together.

## 15. Entitix import file (0.2)

### Sources consulted

| Source | Take-away |
|---|---|
| Entitix's import of organization data (the *Import* page; JSON, a ZIP of CSVs, Excel, XMI, SQL DDL) | A document of rows keyed by data type, the shape Entitix's own export writes, resolved in order: systems, data models (`projects`), entities, columns, relationships, processes with their steps, mappings, glossary terms, data stores (`data_sources`). Rows Entitix already holds are skipped by name; the ids of the file only link its rows to each other; keys of other data types are ignored. |
| Entitix mappings (step column mappings) | A mapping is a step's use (`READ`, `WRITE`, `UPDATE`, `VALIDATE`, `DELETE`) of a source column, optionally into a target column. The import skips a second mapping of the same step, column and usage whatever its target, the API keeps one per step and column, and a target column that does not resolve is dropped without an error. |
| Entitix impact analysis | Column-to-column lineage only through relationships between two columns and mappings with a target column; steps are reached, never crossed. A flow known only between datasets therefore needs a column on both sides. |
| Entitix process catalog (CRUD matrix) | The column a step uses counts with the step's usage, the target column of a mapping as written (`WRITE` is "Create"). |
| Entitix data model | Entity types (`TABLE`, `VIEW`, `KAFKA_TOPIC`, `MESSAGE_QUEUE`, `REST_API`, `FILE`, `DATASET`, `CUSTOM`, ...), data store types (`DATABASE`, `KAFKA_CLUSTER`, `API_GATEWAY`, `MQ_BROKER`, `FILE_SYSTEM`, `CUSTOM`), step types; names hold 255 characters, data types 100; uploads up to 20 MiB by default. |

Measured by importing the export of the sample repository (28 files) through Entitix's own API into an empty
organization: 98 entities, 123 columns, 31 processes with 51 steps, 93 mappings (80 of them column flows) and 24
data stores, every row created without an error; a second import creates nothing. Impact analysis in Entitix
follows `ref.desks.name -> mart.daily_pnl.desk -> mart.v_desk_pnl.desk` (dbt, SQL, DDL) and
`oms.fills -> stg_fills -> fct_positions.position`. A first version that wrote a mapping per column mapping of
each flow lost 15 of 100 mappings, and 15 of 80 column flows, with no error: in 7 a column a filter or join reads
also flowed into a target, and the read without a target came first; in 8 one column fed two targets in one step
(`stg_fills.qty` into `position` and `cost_basis`, `mart.daily_prices` into `risk.exposures` and `exposures_v`).
The tests check the export against a model of these import rules (`tests/entitix_import.py`), which gives the same
counts as Entitix for both versions. The file is 130 KB.

### ADR-34: Entitix's own import document as an output format
*Context:* `lineage.json` and `lineage.csv` are the scanner's reports, not a document of Entitix's data types, so
neither imports into Entitix as it is. *Decision:* an exporter `entitix` writes `lineage.entitix.json`, the JSON
document Entitix imports, with its data types in the order Entitix resolves them and the ids of the file linking
its rows. JSON, not the ZIP of CSVs, because steps nest in their processes. It is a default format, and the only
one the CLI suggests importing. *Consequences:* a scan imports on the *Import* page without mapping any field;
importing a later scan adds what is new (Entitix skips what it holds by name) and never removes what a scan no
longer finds.

### ADR-35: Datasets as entities, jobs as processes, flows as column mappings
*Context:* Entitix draws lineage between columns only, through the mappings of process steps; the scanner knows
datasets, jobs, accesses and flows, often without columns. *Decision:* an entity per dataset (a table by its SQL
name when no other table of the scan has it, anything else by its URI; typed by its kind), a data store per
namespace, and the columns column lineage names, plus `*` for a dataset as a whole. A process per job; the tasks
of a workflow (Airflow DAG, Dagster or Prefect workflow, Step Functions state machine) are its steps in dependency order. A column
mapping of a flow is a `READ` of the source column into the target column, a flow without columns a `READ` of
`*` into `*`, a dataset-level input (filter, join, grouping) a `READ` without a target, and a read or write that no
flow of its job explains a `READ`, `WRITE` or `UPDATE` of `*`. Columns are of type `UNKNOWN`; dynamic datasets and
references are left out. *Consequences:* Entitix's impact analysis crosses files, jobs and languages as
`lineage-scan impact` does; a table already documented in Entitix under its SQL name gets the scanned columns and
flows; `*` columns are visible in the data model as markers of whole-dataset lineage.

### ADR-36: One target per column of a step
*Context:* Entitix keeps one mapping of a step, a column and a usage, and the scanner often has more: a column a
filter reads and also selects, a job writing one input to two outputs. *Decision:* a read without a target is left
out where the step also maps the column to a target (the step reads it either way); a column a step maps to
several targets is mapped, for each target, by a step of its own after it, `<step> → <target>` ("What `<step>`
writes to `<target>`", the target in its metadata). Rejected: a step per output for every job (more steps for
every job with two outputs, and two target columns of one table would still collide), relationships (they are the
foreign keys of the data model), and a change of Entitix's rule (the export has to import into the releases that
have it). *Consequences:* no flow is lost; a column that gains a second target in a later scan moves to new steps
while the old mapping stays (an import never deletes), so its flow is drawn twice, which impact analysis tolerates
as it visits a column once.

## 16. Columns and API attributes

### Sources consulted

| Source | Take-away |
|---|---|
| Entitix harvest of OpenAPI and Avro documents | An OpenAPI schema is a `REST_API` entity whose columns are its top-level properties, an Avro record a `KAFKA_TOPIC` entity whose columns are its fields. Types: `date` / `timestamp` for a `date` / `date-time` string, `bigint` for an `int64` integer, `integer`, `decimal` for a number, `boolean`, `array`, `object`, `varchar(n)` for a string of `maxLength` n, the schema's name for a `$ref`; Avro logical types `timestamp`, `date`, `decimal(p,s)`, `uuid`. A column is nullable unless the property is required (Avro: unless the type is a union with `null`). |
| Entitix columns | `data_type` (100 characters), `is_nullable`, `is_primary_key`, `is_unique`, `description`; the import creates a column once per entity and name and skips it afterwards, so a later scan does not change the type of a column already imported. |
| [OpenAPI 3.0 / 3.1](https://spec.openapis.org/oas/v3.1.0) | Payloads are the `schema` of a media type in `requestBody.content` and `responses.<code>.content`; request bodies, responses and parameters may be `$ref`s into `components`. `nullable: true` (3.0) became `type: [..., "null"]` (3.1). |
| [Swagger 2.0](https://swagger.io/specification/v2/) | The request payload is the `schema` of the one `in: body` parameter (operation or path level, or a `$ref` into `parameters`), a response payload the response's `schema`; schemas live in `definitions`. |
| [JSON Schema](https://json-schema.org/understanding-json-schema/reference/combining) | `allOf` - all subschemas apply (their properties add up, `required` too); `oneOf` / `anyOf` - one or some apply, so a property of one alternative is never required by the payload as a whole. |
| [AsyncAPI 2.6](https://v2.asyncapi.com/docs/reference/specification/v2.6.0) and [3.0](https://www.asyncapi.com/docs/reference/specification/v3.0.0) | 2.x: a channel's `publish` / `subscribe` operation has a `message` (or `oneOf` messages) with a `payload` and a `schemaFormat` (JSON Schema by default, or Avro). 3.0: a channel has `messages`; a payload may be a Multi Format Schema Object (`schemaFormat` + `schema`). |
| [Avro 1.11](https://avro.apache.org/docs/1.11.1/specification/) | A record has `fields` with `name`, `type`, `doc`; logical types annotate primitive types; a union lists types, `null` among them for an optional field. |
| [dbt](https://docs.getdbt.com/reference/resource-properties/constraints) properties, `manifest.json`, `catalog.json` | Columns have `data_type` (required by model contracts), `description`, `constraints` (`not_null`, `primary_key`, `unique`, `check`, ...) and `data_tests` / `tests` (`not_null`, written as a name or as `{not_null: {...}}`). The catalog has the warehouse's `type`, `comment` and `index` of each column. |
| sqlglot `ColumnDef` | A column definition holds its `kind` (a `DataType`, written in the dialect), and constraints: `NotNullColumnConstraint` (`allow_null` for an explicit `NULL`), `PrimaryKeyColumnConstraint`, `CommentColumnConstraint`; a table-level `PRIMARY KEY (a, b)` (possibly named by `CONSTRAINT`) lists the key columns. |
| Infrastructure schemas | Glue `Column` (`Name`, `Type`, `Comment`), S3 Tables `SchemaField` (`Name`, `Type`, `Required`), BigQuery fields (`name`, `type`, `mode` `NULLABLE` / `REQUIRED` / `REPEATED`, `description`), Terraform `snowflake_table` and `databricks_sql_table` `column` blocks (`name`, `type`, `nullable`, `comment`), Athena view metadata (`name`, `type`). |
| `information_schema.columns` | `data_type`, `is_nullable` (`YES` / `NO`), `ordinal_position`; comments are vendor columns (`column_comment` in MySQL). |
| [OpenLineage `SchemaDatasetFacet`](https://openlineage.io/docs/spec/facets/dataset-facets/schema) | `fields` of `name`, `type` and `description` (and nested `fields`), for inputs and outputs alike. |

Measured on the sample repository: of 98 entities, 7 get declared columns - 5 tables (DDL, Terraform BigQuery and
Glue, dbt documentation of a model) and the 2 OpenAPI endpoints, whose payload fields were not in the export
before - giving 137 columns (123 before), 21 of them typed and 10 not null. Imported through Entitix's own API into
an empty organization, every row is created without an error (98 entities, 137 columns, 51 steps, 93 mappings, 80
column flows), and the columns hold the types and nullability of their sources: `mart.daily_pnl.pnl`
`DECIMAL(18, 2)`, `research_prod.signals.score` `FLOAT64`, `fct_positions.account` `varchar` not null (a dbt
`not_null` test), the `REST_API` attribute `.../positions/{account}.quantity` `bigint` not null,
`.../orders.accepted_at` `timestamp`. The import file grows from 129 KB to 135 KB, `lineage.json` from 124 KB to
130 KB.

### ADR-37: Fields of a dataset, completed across their sources
*Context:* the catalog knew column names - all SQL lineage needs - and Entitix columns were `UNKNOWN`, though DDL,
dbt, warehouse catalogs and infrastructure say much more, each a part: DDL types and keys, dbt descriptions and
tests, catalog comments. *Decision:* `SchemaField` (name, data type, nullable or unknown, primary key, description)
and `DatasetSchema` in the domain. A catalog relation carries its fields next to its column names; the most
trusted source still decides the columns, and a less trusted one completes their details instead of being
dropped. Details are kept as each source writes them (no normalisation of types across dialects), stay out of the
catalog's fingerprint (they change no lineage, so no cached result) and reach the graph after the scan, for tables
of the graph the catalog knows. Inferred views keep names only. *Consequences:* `lineage.json` gets `schemas`
(report schema 1.2; 1.1 documents still load), OpenLineage `schema` facets get types and descriptions on inputs
and outputs, Entitix entities get their columns in declared order with types, nullability and keys; a column no
source types stays `UNKNOWN`.

### ADR-38: Payload fields of API endpoints and messages, as Entitix harvests them
*Context:* an endpoint or a topic was a dataset without attributes, while Entitix's own harvest of the same
OpenAPI or Avro document gives it columns. *Decision:* the fields of an endpoint are the top-level properties of
its payloads (what `GET` returns, then what the other operations are sent and return, successful responses only),
and those of a channel the payloads of its messages, read through local `$ref`s, `allOf` (merged), `oneOf` /
`anyOf` (united, never required) and arrays (their items); types follow Entitix's harvest, and so does
nullability, except where the schema says more than `required`: a required property declared `nullable: true` or
`type: [..., "null"]` (OpenAPI 3.1) is nullable, as its value may be null, where the harvest marks it not null.
Rejected: an entity per component schema (that is what the harvest already does, and it does not say which
endpoint carries it), nested fields as dotted columns (a payload's shape, not a flat table; the harvest keeps them
as one field typed by its schema), and following `$ref`s into other files (reading files outside the document
being extracted would make results depend on other files without the cache knowing). *Consequences:* endpoints
and topics found in a repository import with the attributes Entitix would harvest, so the two meet on the same
entity and column names; error responses and request parameters other than bodies are not fields.

## 17. Readable names in Entitix

### Sources consulted

| Source | Take-away |
|---|---|
| Entitix demo data models (the organization every installation starts with) | Entities are named as their systems name them: Kafka topics `cards.authorisation.v1`, queues `PAY.IN.SWIFT.PACS002`, REST APIs `Accounts API · GET /accounts`, gRPC methods `FraudScoring/ScorePayment`, tables and views `v_customer_360`, files `bfg_scv_file`; " · " joins a context and what it qualifies. Processes have names people say ("Daily FX rate load"). |
| Entitix naming policies (demo) | A rule checks entity names by type: `KAFKA_TOPIC` names match `[a-z]+(\.[a-z]+)+\.v[0-9]+`, so `kafka://cards.authorisation.v1` breaks the organization's own policy and `cards.authorisation.v1` keeps it. |
| Entitix data model | An entity name is unique in an organization, and the import skips a row whose name it holds. A process name is unique in its data model, but the import finds the process of a mapping by name in the whole organization (the last of one name wins), so processes of two repositories imported into one organization need names of their own. Steps are found by name within their process. |
| Scan of the Entitix repository (606 entities, 483 processes) | 409 endpoints in the `endpoint` namespace (relative URLs of the web client) named `endpoint://...`, 25 of them with query strings (`activity/recent?limit={limit}`); 406 processes without a mapping (configuration files, CI workflows, migrations naming a database); topics doubled as `kafka://<topic>/`, read from `lineage-report/lineage.entitix.json`, the report of the previous scan inside the repository. |

Measured on the scan of the Entitix repository (its `main` of 2026-12-16): 753 entities, none named with a scheme the
scanner made up (`endpoint://`, `file://`, `kafka://`, `warehouse://`); 16 keep a real URI (11 PostgreSQL and 2
SQLite databases, 3 objects in S3 and ADLS); 7 entities stand for calls of one endpoint with other query strings;
106 processes with 147 steps, of 599 jobs (the 493 that only name data stores are no process). On the sample repository: 98 entities, 21
processes instead of 31, 41 steps instead of 51, and the same 93 mappings and 80 column flows. Both import into
Entitix through its API with every row created and nothing skipped; impact analysis follows the same paths
(`ref.desks -> mart.v_desk_pnl.desk`, `oms.fills -> fct_positions.position`).

### ADR-39: Entities named as their systems name them
*Context:* ADR-35 named every entity but a table by its URI, so Entitix lists `endpoint://admin/users/?page={page}`
and `file://../tsconfig.json`, unlike its own data models and against its naming policies. *Decision:* an entity is
named by what its system calls the dataset: a table by its SQL name, a file by its path, a topic or a queue by its
name, an endpoint by its API (the host, or `<project> API` for the relative URLs of the code base) and its path
without query string or fragment, market data by vendor and instrument; an object in a bucket and a database keep
their URI, the name people write for them. Datasets of one name in one namespace are one entity (one endpoint,
called with other query strings). Where datasets of several namespaces share a name, each gets its system after a
" · " (`orders · warehouse`, `fills · kafka a:9092`), and its URI where even that is shared. The URI is the first
thing the description says. Supersedes the naming of ADR-35. *Consequences:* entity lists read like Entitix's own
and topics pass its naming policy; an entity's name depends on the other datasets of the scan when two systems share
a name, as table names did; a scan exported by 0.2.0 imports under the old names, so its entities stay next to the
new ones (an import adds, never renames).

### ADR-40: Processes are the jobs that use data, named `<job> · <project>`
*Context:* every job was a process named `<project>: <job>`, also the files that only name a data store, whose
references ADR-35 leaves out, so most processes had no step that does anything. *Decision:* a process is written
when one of its steps maps a column; its name is the job, then the project (the import finds the process of a
mapping by name in the whole organization, so two repositories' `dags/etl.py` must not share a name); the one step
of a job that is no workflow is named after its file. *Consequences:* the process catalog lists what moves data;
the data stores a configuration names are still entities (the inventory), only without a process; a process name
still carries its repository, now after what it is.

### ADR-41: A scan does not read the reports of the last one
*Context:* the default output directory, `lineage-report/` in the current directory, is inside the repository when
one scans `.`; the next scan read the reports as configuration files and found every dataset again, as strings
(`kafka://<topic>/`), growing with each scan. *Decision:* `lineage-report/` is a default exclude, and the CLI
excludes its output directory when it is inside the scanned path. *Consequences:* scans of a repository are
repeatable wherever their reports go; reports kept under another name and outside the current output directory are
still read, as any other file.

## 18. A data model in Entitix: APIs with their endpoints, tables with their columns

### Sources consulted

| Source | Take-away |
|---|---|
| Entitix demo data models | A REST API is an entity per operation (`Accounts API · GET /accounts`), whose columns are the fields of its payload (`iban string`, `availableBalance number`); gRPC and SOAP services alike (`FraudScoring/ScorePayment`, `CustomerService.GetCustomerDetails`). |
| Entitix OpenAPI harvest | An entity per schema of `components.schemas` (`UserResponse`, `Token`), its properties the columns - not an entity per path. |
| Entitix database harvest | Columns typed as SQLAlchemy's inspector names them in the database: `VARCHAR(255)`, `INTEGER`, `TIMESTAMP`, `TEXT`, `BOOLEAN`, `JSON`. |
| Entitix import | A mapping of a process step names the column it uses, so a use of a whole dataset needs a column that stands for it. |
| SQLAlchemy 2.0, declarative mapping (docs.sqlalchemy.org/20/orm/declarative_tables.html, /orm/declarative_mixins.html, /core/type_basics.html) | A model's table is `__tablename__` (`schema` in `__table_args__`); its columns are `Column` / `mapped_column` attributes, also those of mixins, and bare `Mapped[X]` annotations; a column is nullable unless it is a primary key or says `nullable=False`, and a `mapped_column` without `nullable` takes it from `Optional` in its annotation; without a type, a `mapped_column` takes it from the annotation through the default `type_annotation_map` (`int` `Integer`, `str` `String`, `datetime` `DateTime`, `Decimal` `Numeric`, `uuid.UUID` `Uuid` ...). Generic types compile to `INTEGER`, `VARCHAR(n)`, `TIMESTAMP`, `NUMERIC(p, s)`, `BLOB`. |
| Scan of the Entitix repository, section 17 | Its 579 REST API entities were the 559 relative URLs of its web client, a query string or a leading `/` apart, each with the one column `*`; none of its 91 tables had a column, though its 69 SQLAlchemy models declare 692; the rest were strings that are no data: `attachment; filename=project_{id}_export.json` (a header), `e.g. /data/exports/users.csv` (a placeholder text), `../tsconfig.json` and `backend/requirements*.txt` (tool files a configuration names), `information_schema.tables` and `pg_type` (the catalog of the database), `{table_name}`, the icons and pages a landing-page build writes, the fixtures of the tests, the URLs (`schema.omg.org`, `googletagmanager.com`) and connection strings the code only mentions. |

The person the import file is made for chose, between an entity per operation (the demo data), an entity per
resource, an entity per payload schema (the harvest) and an entity per API: **an entity per API whose columns are its
endpoints**. A code base calls hundreds of endpoints of its own API, mostly without a specification, and an entity
of its own for each is no data model; the endpoints of one API, its columns, are what a data model of the client
holds, and a column per endpoint keeps the lineage of each call.

Measured on the scan of the Entitix repository: 90 entities instead of 753, with 942 columns instead of 615; 69 of
its 73 tables have their columns, types, nullability, keys and foreign keys from the models (the other 4 are named
only by SQL in demo content); its API is one entity of 220 endpoints, each typed by its methods (`GET, PUT, DELETE`);
42 processes with 339 mappings (the tests' are gone); 17 entities have only `*` instead of 599; 7 data sources
instead of 32. On the sample repository: 78 entities instead of 98, 6 APIs with their endpoints, the same 93
mappings and 80 column flows. Both import into Entitix with every row created, nothing skipped and nothing created
a second time; impact analysis follows the same paths (`ref.desks -> mart.v_desk_pnl.desk`, `oms.fills ->
fct_positions.position`). A scan of the Entitix repository takes as long as before; editing a module that declares
no table keeps the cached schema catalog.

### ADR-42: SQLAlchemy models are a source of table schemas
*Context:* web applications declare their tables in ORM models, not in DDL; the scanner found their tables
(`__tablename__`) but no column. *Decision:* `OrmSchemaProvider` reads Python modules with `ast` (nothing is
imported): models with a `__tablename__` and their `Column` / `mapped_column` attributes and bare `Mapped[...]`
annotations, the columns of mixins of the same module, and `Table("name", metadata, Column(...))`. Names are
resolved through the module's imports (`Column as SAColumn`, `sa.Column`, `db.Column`), so a model named `Column`
is no column. Types are written as the database names them (`String(255)` is `VARCHAR(255)`,
`DateTime(timezone=True)` `TIMESTAMP WITH TIME ZONE`, an annotation's type through SQLAlchemy's default map),
nullability follows SQLAlchemy's rules, a foreign key is named in the description. A provider may set a `hint`, so
the collector gives it only the files whose content matches: the other Python files are no input of the catalog.
*Consequences:* the tables of an application have their columns in every report and in Entitix, typed like
Entitix's database harvest types them; Django, SQLModel and Peewee models, mixins of other modules, `declared_attr`
and single-table inheritance are not read; migrations (Alembic) are not replayed - the models are the schema.

### ADR-43: Entitix documents what the code base does with data
*Context:* the import file held every dataset of the scan, so Entitix listed what the tests use, strings that only
look like data and data stores the code only mentions, each with the one column `*` of type `UNKNOWN`. *Decision:*
the import file keeps the evidence outside the tests (directories `test`, `tests`, `testing`, `__tests__`, `e2e`,
`cypress`; `test_*.py`, `*_test.py`, `*_test.go`, `conftest.py`, `*.test.ts`, `*.spec.ts`, `*Test.java`, `*_spec.rb`),
and of it the datasets some evidence at `MEDIUM` confidence names and the code reads, writes or calls, or a schema
declares. A name that is only a placeholder, the files of a web site and the catalogs of a database are no data;
the literal classifier no longer takes prose or a header around a path for a path, nor a configuration's path to a
tool file (`tsconfig*.json`, `requirements*.txt`) for data; the SQL analyzer leaves out catalog tables
(`information_schema`, `pg_catalog`, `pg_*`, `sqlite_master`). A database is the data source of its tables, not an
entity. `*` has the type `ALL`. *Consequences:* the data model is the data the code base uses, as sure as the scan
is of it; the reports keep everything, with confidence; a data store a configuration only names is no longer in
Entitix (it is in the HTML report's inventory) - supersedes the inventory part of ADR-35 for Entitix.

### ADR-44: An API is an entity, its endpoints are its columns
*Context:* ADR-39 made every endpoint an entity (`<api> · <path>`); a web client calling 220 endpoints of its own
API gave 579 entities, each with the one column `*`. *Decision:* an API, its host (or `<project> API` for relative
URLs), is one entity; its columns are its endpoints, by path without query string or fragment, typed by the HTTP
methods the code calls them with (`HTTP` where no call says), with the URIs of their calls and the fields their
specification gives in the description. Every mapping of a call or a flow of an endpoint is a mapping of its column;
the HTTP and HTTPS URLs of one host are one API. Supersedes the endpoint naming of ADR-39. *Consequences:* the
API of a code base reads as one data model, impact analysis still names the endpoint a file calls, and a GET and a
PUT of one endpoint by one step are its read and its write; the payload fields of an endpoint are no columns of
their own (their lineage is the endpoint's), unlike the demo data and the harvest, which document an operation or a
schema with its fields.

## 19. Applications end to end: APIs by resource, linked to their tables

### Sources consulted

| Source | Take-away |
|---|---|
| Import of section 18's file into Entitix, judged by the person it is made for | One entity holding every endpoint is as little use as one per endpoint: its resources (users, orders) are what one relates to data. Processes named by file paths say nothing. `*` and "delete `*`" say nothing, and Entitix draws lineage between columns, so it shows nothing for them. |
| Entitix import and lineage graph | A mapping has a step, a usage (create, read, update, delete), a column and at most one target column; impact analysis goes from a column through the steps that read it to their targets. Only a mapping with a target links two entities. |
| [FastAPI, Bigger Applications](https://fastapi.tiangolo.com/tutorial/bigger-applications/) | A router has a `prefix`, `include_router` adds one before it, and a router may be included several times under different prefixes. |
| [Flask, Blueprints](https://flask.palletsprojects.com/en/stable/blueprints/) and [API](https://flask.palletsprojects.com/en/stable/api/) | What `register_blueprint` is given overrides the blueprint's own defaults; nested blueprints are prefixed with their parent's prefix. |
| [SQLAlchemy 2.0, ORM-enabled INSERT, UPDATE and DELETE](https://docs.sqlalchemy.org/en/20/orm/queryguide/dml.html) and the [migration guide](https://docs.sqlalchemy.org/en/20/changelog/migration_20.html) | `select`, `insert`, `update` and `delete` of a model run by `Session.execute`; `Session.query` stays as a legacy interface, with `Query.update` and `Query.delete`. Both styles are in use, also side by side. |
| [Alembic, Working with Branches](https://alembic.sqlalchemy.org/en/latest/branches.html) | A revision names the one it revises in `down_revision`, a merge names several in a tuple. |

### Verified hands-on

* Flask: `register_blueprint(bp, url_prefix="/given")` of a blueprint created with `/own` serves `/given/y`, also for
  a blueprint nested in another; without it, a nested blueprint serves `/parent/child/x`. FastAPI's prefixes add up.
* What a handler returns after a change is the row it changed. Read as a flow, every `POST` and `PUT` would make the table
  a source of the endpoint that writes it, so every change would be a cycle.
* Arguments of a filter choose rows. Passing their taint on made every endpoint that checks a permission first a
  consumer of the tables the check reads.

Measured on the scan of the Entitix repository, against section 18's: 43 APIs of a resource each instead of 4 entities
for hosts; 747 flows instead of 76; 4101 mappings with a target instead of 10, between 362 pairs of entities instead of
8; 68 of 69 tables and 40 of 43 APIs are linked (the others use no table); `*` on 3 entities, all of them files,
instead of on tables and topics; 129 processes of 1046 steps instead of 42 of 46. The four tables and the topics of its
demo content are gone. The file imports with every one of its rows created, a second import creates none, and impact analysis goes from a
table to the endpoints that return it and on to the web client's functions that call them. The scan takes 2.24 s instead of
1.87 s (median of five). On the sample repository, which has no such application: the same flows, 79 entities instead of 78,
145 mappings instead of 93 (the writes and the columns statements name).

A known limit is the size of the picture: Entitix's *Lineage Graph* of a whole application of this size is only an
overview in its default layout; its search, a selected step and impact analysis show the part one asks about.

### ADR-45: An API is an entity per resource
*Context:* ADR-44 made an API one entity of all its endpoints; a code base's own API was one entity of 220 columns that
could be related to nothing in particular. *Decision:* the endpoints of one resource are an entity, `<resource> API`:
the first static segment of the path (`/users/{id}/roles` is of the `users API`), or the segment under the scope of
another resource where the path goes on below it or the server has a module of its own for it
(`/shops/{shopId}/orders/{id}` is of the `orders API`, the action `/shops/{shopId}/close` of the `shops API`). A common prefix such as `/api` or `/v1` is no resource. The API of another
system has its host in the name. A call that matches a route the code base serves is a call of that route, whatever
its parameters are called. Supersedes ADR-44; its columns were superseded in turn by ADR-49. *Consequences:* an API entity is about one
thing and can be related to the tables of that thing; the client and the server of one endpoint meet in one column.

### ADR-46: Processes are named for what they are, and their steps are functions
*(For the API a code base serves, its clients and its migrations: superseded by ADR-51.)*
*Context:* ADR-40 named processes by their job, `frontend/src/api/client.ts`, with one step of the same name, so every call
of a client was made by one step. *Decision:* a process is titled after its module (`Load prices`), as a client of an
API or as the handlers of one (`Users API handlers`), or by its workflow's title; where two would share a title, the
one in the deeper directory gets more of its path. Its steps are the functions that use data. A module with several
objects or classes that do is a process for each. Alembic's revisions are one workflow. The project stays in the name.
Supersedes the naming of ADR-40. *Consequences:* a process reads as an activity and a step as an operation; more
processes, each small; importing over a scan of an earlier version leaves the old names next to the new ones.

### ADR-47: A use names its operation and its columns
*Context:* a use of a table was a `READ` or a `WRITE` of `*`. *Decision:* SQL statements and ORM calls report the
columns they set, select and filter by; a use is mapped to these, with the operation of the statement or the HTTP
method. A use of a whole dataset is one of its declared columns; a delete, and a request that changes a table without
saying which columns, is one of its primary key: the rows. `*` is left for datasets that declare nothing. *Consequences:* a
column's uses say what would break without it; the primary key stands for "rows of this table" where the code
says no more, so a use of a key is not always a use of its value.

### ADR-48: Routes and ORM models are a repository fact, handlers are code that reads and writes their endpoint
*Context:* the endpoint a client calls and the table behind it were two unrelated datasets: the route's path is
composed in one module, the model declared in another, the query written in a third. *Decision:* an
`ApplicationIndex` of models and routes is built in the pre-pass, like the `DagsterIndex`, and traced by the cache.
`OrmInterpreter` turns queries into accesses. The data-flow analysis treats a handler's request parameters as read from
its endpoint and what it returns as written to it - for `GET`, and for `POST` when the handler changes nothing.
Filter arguments pass on only parameters and endpoints, and rows written through an ORM are no copies of rows read before
them. *Consequences:* lineage goes from a table to the client through services in other modules; editing a model or a
mount re-extracts only the files that use it; queries of a model given as an argument stay dynamic.

## 20. Attributes instead of paths, and processes that say what is done

### Sources consulted

| Source | Take-away |
|---|---|
| Import of section 19's file into Entitix, judged by the person it is made for | Splitting an API by resource is right. A path is no attribute: an API has the fields it returns and is sent. A process is what is done, not everything the code around it touches. |
| Entitix's own data models and its OpenAPI harvest | The columns of a `REST_API` entity are the fields of its payloads, typed `string`, `integer`, `timestamp`. Processes have a handful of steps named by an action, each with a few columns. |
| Entitix's diagrams | The process diagram places steps at a fixed distance, so a long description covers the next step. A mapping without a target is drawn as a loop per column, one with a target as a single edge per pair of entities and operation. |
| [FastAPI, Response Model](https://fastapi.tiangolo.com/tutorial/response-model/) | What an endpoint returns is declared by the return annotation or by `response_model`, which takes priority, and may be a list of models. |
| [Pydantic, Fields](https://docs.pydantic.dev/latest/concepts/fields/) | Constraints and descriptions are arguments of `Field(...)`; annotated class variables are no fields. |

### Verified hands-on

* Of the 330 requests the Entitix repository handles, 275 declare what they return or are sent; most of the others delete
  a row and return nothing. Between these fields and the columns of the tables data flow leads to, names agree: handlers copy by name
  (`User(**data.model_dump())`, response models read from rows).
* The table with most names in common is not always the one a request is about: a list of processes shares more names
  with another table than with its own. The path names it.
* In many updates the row is loaded by a helper and set in a loop (`setattr`), so no table is seen; the request that creates
  the same resource shows it.

Measured on the same repository, against section 19's: 45 APIs with their fields, typed, and not one path among 1796
columns; 44 processes of 273 steps instead of 129 of 1046, half of them about two or three entities and none about more
than 12; 1497 of 1586 mappings have a target; 66 of 69 tables and 42 of 45 APIs are linked; `*` on one entity, an API of
another system the code says nothing about. The file imports without an error and a second import creates nothing. The scan
takes 2.56 s instead of 1.78 s without the application model (median of five). The sample repository serves no API: 79
entities, 145 mappings and 59 flows as before.

### ADR-49: The attributes of an API are the fields of its payloads
*Context:* ADR-44 and ADR-45 made endpoints the columns of an API. *Decision:* its columns are the fields its endpoints
return and are sent, from a specification or from the code - Pydantic models with their bases, or the keys of returned
dictionaries -, typed as in OpenAPI; a page of items is its items. Where nothing declares them, they are the parameters of
its calls. Paths are in the description of the entity and the methods in the metadata of the steps. *Consequences:* an API
can be compared with a table attribute by attribute; a field of one endpoint is not told apart from a field of the same name of
another endpoint of the resource.

### ADR-50: Names say which column is which field, where data flow says rows get there
*Context:* data flow ends at `return rows`; the copying is done by a framework. *Decision:* the table the path names, or
the one sharing most fields, gives the fields named as its columns; other tables give those named after them (`group_name`
is `groups.name`), counts and lists of their rows (their key), and uncommon names only they have. A `PUT` or `DELETE` of one
item whose handler shows no table changes the one its resource is created in, or else read from (`web.resource`, medium
confidence). Tables that share nothing keep a flow without columns. *Consequences:* permission checks and logs fall away by
themselves; a field renamed or computed in code is not mapped, which is a gap rather than a wrong claim.

### ADR-51: A process is what is done
*Context:* ADR-46 made a process of every module that touches data. *Decision:* where the code base serves an API, its
requests are its activity: a process per resource (`Manage orders`, `View orders`), a step per request, with the fields it
stores, or else those it returns, and the rows it deletes. The clients of that API, modules that only lend functions to
handlers, migrations and seeds are left out; modules that run by themselves stay. Steps are named as actions and carry no
description. Everything left out of the Entitix file is still in `lineage.json` and the HTML report. *Consequences:*
Entitix shows no calls of the web client, and a request whose fields match no column is no step.

## 21. Areas: a data model for each part of a code base

### Sources consulted

| Source | Take-away |
|---|---|
| Import of section 20's file into Entitix, judged by the person it is made for | Data maps are made by areas and systems. 114 entities in one data model are not readable, however good each of them is. |
| Entitix's import | Systems and data models are imported, subject areas (groups of data models) are not. An entity has one data model and may be shown in others. Data models are matched by name in the organization. |
| [Blondel et al., Fast unfolding of communities in large networks](https://arxiv.org/abs/0803.0476) | The Louvain method: greedy modularity, level by level. Fast, and simple enough to need no dependency. |
| [Fortunato and Barthelemy, Resolution limit in community detection](https://arxiv.org/abs/physics/0605036) | Modularity merges small groups in large graphs; a resolution parameter sets the scale. |

### Verified hands-on

On the same repository (69 tables, 45 APIs, 44 processes):

* An area per process gives 45 areas, too many to be a map; a process and the tables only it changes are its core all the same.
* Foreign keys alone join everything: a handful of tables (the tenant, the user) are referred to by most others.
* Processes, changes, foreign keys without those tables, and modules together give 22 areas, and the data model of the
  repository with the 5 entities linked to nothing. Entities used by several areas are shown in each, so a data model has
  2 to 14 entities. A second import creates nothing.
* An API whose handler only reads can end up alone with its process, where its tables are tied by keys and a module; it
  belongs to the area it is linked with most.

The same rules on nine public repositories, scanned at their heads of 2026-12-19, divided badly: they had been fitted to one
application. With folders and names, without migrations, and with the smallest areas joined beyond 40 (ADR-53):

| Repository | Entities | Data models | In the one of the rest |
|---|---|---|---|
| The application above (FastAPI, SQLAlchemy) | 114 | 23 → 23 | 5 → 5 |
| dbt-labs/jaffle-shop (dbt) | 21 | 8 → 9 | 1 → 1 |
| saleor/saleor (Django) | 101 | 21 → 10 | 6 → 19 |
| Netflix/dispatch (FastAPI, a package per domain) | 202 | 16 → 34 | 75 → 15 |
| polarsource/polar (FastAPI, a package per domain) | 298 | 25 → 35 | 151 → 26 |
| apache/superset (Flask, React) | 186 | 25 → 30 | 75 → 48 |
| mattermost/mattermost (Go, React) | 280 | 39 → 41 | 127 → 82 |
| cal-itp/data-infra (a large dbt project) | 1157 | 285 → 41 | 153 → 6 |

* Counts say little without names: saleor had 6 entities left over because every migration was an area (*0196 slug unique
  constraint*); now its areas are *Account*, *Order*, *Product*, *Discount*, *Payment*. Those of data-infra are *GTFS*,
  *Payments*, *NTD assets*, as its folders are; the largest has 158 entities, for people to split.
* spring-petclinic (8 entities) and full-stack-fastapi-template (10) are one data model, as small scans are.
* A folder says nothing when it is a layer (`models`, `staging`) or holds a good part of everything (`src/shop`).
* mattermost keeps its SQL in one folder and its table names are single words (`channelmembers`): 82 of 280 entities stay
  in the data model of the rest. There the plan of people has most to do.
* Modules whose models are only in SQLAlchemy 2's style (`Mapped[...]`, `mapped_column`) were skipped by the hint that
  saves parsing; in polar that were 118 of 124 modules with models.

### ADR-52: The scanner proposes areas, people decide them
*Context:* what belongs together can be read from code, what the business calls it and where it ends cannot. *Decision:* the Entitix
exporter divides entities into the communities of a graph of processes, tables, APIs and modules, named after the process
that does most in them. `lineage-scan areas` writes that to a file of the repository; a scan follows the file and places
only what it does not name. Up to 20 entities are one data model. *Alternatives:* leaving it to people alone - every import
would start with sorting a hundred entities by hand, and new tables would stay unsorted; only the automatic division - a
change of the code could move entities people had placed. *Consequences:* areas are stable once the file is committed and reviewed
like code; renaming an area after an import creates a new data model in Entitix, as it matches by name; areas of one
name in two repositories share a data model.

### ADR-53: Folders and names divide where processes do not
*Context:* where the scanner does not see how a handler reaches its tables, nothing but foreign keys linked them, and most
entities stayed undivided. *Decision:* an entity is linked with its topics - the folder most of its evidence is in, its
name in the singular without the prefix of a layer, and the name its own begins with (`order_items`: `order`) - as weakly as
with a process that uses it, so that processes still decide where there are any. Folders named after layers, or holding more
than 30 entities and a sixth of them all, or half of them, are no topics. Migrations are the history of a schema: no processes, no areas,
though the folder above them counts (`orders/migrations`). Beyond 40 areas the smallest joins the one it is linked with
most, again and again; what is linked with none is left over. *Alternatives:* a lower resolution for large graphs - it
merged the largest areas (336 entities) and left the small ones; the folder tree itself - it divides by layer where
the code is organised so. *Consequences:* areas are called what the developers call them; a code base organised by
layer, with names that share nothing, still depends on its processes.

## 22. SQLModel, and models that inherit across modules

### Sources consulted

| Source | Take-away |
|---|---|
| [SQLModel, Create a Table](https://sqlmodel.tiangolo.com/tutorial/create-db-and-table/) | `table=True` makes a class a *table model*; without it a class is only a data model. The example `class Hero(SQLModel, table=True)` creates `hero`. |
| [SQLModel, Multiple Models with FastAPI](https://sqlmodel.tiangolo.com/tutorial/fastapi/multiple-models/) | Fields are declared once in a data model (`HeroBase`) and inherited by the table model and by the models of requests and responses; "only inherit from data models, don't inherit from table models". |
| SQLModel 0.0.51 source (`get_sqlalchemy_type`, `get_column_from_field`) | The type of a column comes from `sa_column`, else `sa_type`, else the annotation: an `Enum` subclass is an enum, `str`, `EmailStr`, paths and IP addresses are `AutoString` (`VARCHAR`, with `max_length`), `Decimal` is `Numeric(max_digits, decimal_places)`, `datetime` a timestamp, `uuid.UUID` `Uuid`. A column is nullable when it is no primary key and the annotation admits `None`, unless `nullable` says otherwise. |
| [full-stack-fastapi-template](https://github.com/fastapi/full-stack-fastapi-template) (head of 2026-12-20) | How SQLModel applications are written: `session.exec(select(Item)...)`, `select(func.count()).select_from(Item)`, `Item.model_validate(item_in, update={"owner_id": ...})`, `db_user.sqlmodel_update(user_data)`; the session and the user are `Annotated[..., Depends(...)]` aliases of a module of their own (`SessionDep`, `CurrentUser`). |

### Verified hands-on (SQLModel 0.0.51, SQLAlchemy 2.1.10, PostgreSQL dialect)

* `CreateTable` of a table model whose fields come from a chain of data models of another module lists the inherited
  fields after its own; `Relationship` fields and `ClassVar`s are no columns; `sa_column=Column("remark", Text)` names the
  column; `sa_column_kwargs={"name": ..., "comment": ...}` renames and comments it; `Field(foreign_key="team.id")`
  makes a `FOREIGN KEY`. `Annotated[str, Field(max_length=9)]` is `VARCHAR(9)`.
* A `Literal[...]` annotation has no SQLAlchemy type in 0.0.51 (`issubclass() arg 1 must be a class`).
* polar declares the key and the timestamps of 118 of its models in `RecordModel` of `polar.kit.db.models`, a module
  of its own; a model knew only the columns of its own module.

Measured at the heads of 2026-12-20, against 0.3.0: the template's two tables have their columns and types (none before);
its handlers read and write them (`item`, `user`) instead of five dynamic `execute`s, with 26 flows instead of 8, those
between an endpoint and its table with columns (`title`, `description`, `id`). polar gets 815 accesses through its models
it did not see before and 67 fewer dynamic `execute`s; its 133 typed tables are those of before, now with the columns of
their mixins. The Entitix repository, dispatch, saleor and plane give the same flows and accesses as before. A scan of polar
(2,615 Python files) takes 18.1 s instead of 16.4 s (median of five): 938 modules are parsed for models instead of about
600, the mixins among them. Walking only the statements of a module for its imports and classes, instead of every node,
took the pre-passes of polar from 8.4 s to 6.2 s.

### ADR-54: A model is a class of the repository, with what its bases of any module declare
*Context:* ADR-42 read the mixins of a model's own module, and only classes with a `__tablename__`; SQLModel applications
declare tables with `table=True` and fields inherited from data models elsewhere. *Decision:* the classes of all Python
modules with models (`declarations.class_declarations`) are a repository fact of the schema and application pre-passes;
a base is followed wherever it is declared, through imports, re-exports and packages that import with `*`. A SQLModel
class with `table=True` is a table named after the class unless a `__tablename__` says otherwise, its columns typed as
SQLModel derives them. `Item.model_validate(...)` (and the older `from_orm`, `parse_obj`) inserts a row, `sqlmodel_update`
updates one, `select(func.count()).select_from(Item)` reads the table. *Consequences:* a mixin that declares a key is
seen by every model of the code base; the ORM schema provider reads all its files at once, so a model's columns change
with its bases, as the catalog's key already did with their files.

## 23. Django models and their queries

### Sources consulted

| Source | Take-away |
|---|---|
| [Django 6.1, Models](https://docs.djangoproject.com/en/6.1/topics/db/models/) | A model's table is `<app label>_<model name>` unless `Meta.db_table` names it; the fields of an abstract base are the model's, "or be removed with `None`"; a child of a concrete model gets "a OneToOneField linking your child class back to" its parent (`place_ptr`); a proxy has its parent's table. |
| [Django 6.1, Settings: DEFAULT_AUTO_FIELD](https://docs.djangoproject.com/en/6.1/ref/settings/#default-auto-field) | The key Django adds is a `BigAutoField`; "Changed in Django 6.0: In older versions, the default value is `django.db.models.AutoField`". An `AppConfig` may say otherwise (`default_auto_field`), as those of `django.contrib` do. |
| [Django 6.1, Making queries](https://docs.djangoproject.com/en/6.1/topics/db/queries/) | "To span a relationship, use the field name of related fields across models, separated by double underscores"; a reverse relation is named "using the lowercase name of the model" unless `related_query_name` says otherwise; `update()` "is converted directly to an SQL statement" and runs no `save()`. |
| [Django 6.1, Related objects reference](https://docs.djangoproject.com/en/6.1/ref/models/relations/) | `create()` of a related manager saves a row with the foreign key set; `add()`, `remove()`, `clear()` of the rows a foreign key reaches change that key; those of a many-to-many relation "create the relationships using `QuerySet.bulk_create()`" (and delete them) in the table that joins the two. |
| [Django 6.1, Model instance reference](https://docs.djangoproject.com/en/6.1/ref/models/instances/) | `save()` updates every field of a row with a key ("A value of `None` will perform an update on all fields"); with `update_fields` "only the fields named in that list will be updated". |
| healthchecks, NetBox, Plane, paperless-ngx, Saleor (heads of 2026-12-20) | How Django code queries: 33,178 calls on `objects`, others on managers of its own (`issue_objects`) and `_default_manager`; `save()` 5,735 times, `save(update_fields=[...])` hundreds; `get_object_or_404(Check, code=code)`; reverse managers (`check.ping_set`, `count()`, `all()`, `create()`). Every one of them sets `DEFAULT_AUTO_FIELD` (`AutoField` or `BigAutoField`), three a user model of their own; NetBox's packages re-export models with `import *`, its abstract bases live in modules that import no field of Django. |

### Verified hands-on (Django 6.1.4, PostgreSQL backend)

A project of three apps - a user model of its own deriving from `AbstractUser` (without `email`), an app label set by
its `AppConfig`, an abstract base, a foreign key to `settings.AUTH_USER_MODEL`, one to `"self"`, a one-to-one with
`db_column`, a many-to-many field, `ArrayField`, the child of a concrete model and a proxy - gives 13 tables. For
every one of them, the columns the scanner reads (names, order, types, nullability, keys, what they refer to) are those
of `_meta.local_concrete_fields` with `Field.db_type()`: `VARCHAR(5)[]`, `NUMERIC(12, 2)`, `TIMESTAMP WITH TIME
ZONE`, `INET`, `BYTEA`, a foreign key typed as the key it refers to, `order_ptr_id` as the child's key,
`<table>_<field>` with `id`, `<model>_id`, `<target>_id` for the many-to-many field, the tables of `auth` for the user
model's groups and permissions, and no `auth_user`, which the user model replaces. The tables of healthchecks match its
models where we compared them by hand (`api_ping`: `BigAutoField` key, `owner_id` typed as the `AutoField` of `Check`).
The code of the cloned projects was not run.

Measured at the heads of 2026-12-20, against the release before (0.3.0 with the fix of section 22): healthchecks
has 16 tables instead of 2, 14 with their columns, and 1,813 accesses to them through its models; NetBox 234 instead
of 67 (180 with columns, 11,180 accesses); paperless-ngx 79 instead of 14 (65, 5,181); Plane's 118 tables have
columns for 96 of them (none before, 6,046 accesses); Saleor 221 instead of 147 (136, 14,810); Django REST
framework's test models are 81 tables. The models of cookiecutter-django are templates (`{{cookiecutter.project_slug}}`)
and no Python. Reads and writes through Django's ORM made co-occurrence (ADR-19) guess flows between tables:
193 in healthchecks, `api_ping -> accounts_profile` where `pings.exists()` decides whether `profile.save()` runs.
Without those guesses (ADR-56) it has 8 flows; the same rule takes 8, 22, 284 and 1 guessed flows (all inferred, of
confidence 0.35, from a table to an ORM write) from the Entitix repository, dispatch, polar and the FastAPI template
(`user -> item`), and changes no other flow or access of theirs. The flows of Django's endpoints wait for its routes.

A scan takes, median of five: Saleor (4,288 files) 9.97 s instead of 9.25 s, NetBox 7.91 s instead of 6.34 s, Plane
4.82 s instead of 4.70 s, healthchecks 1.12 s instead of 1.00 s; polar 16.3 s instead of 17.2 s and the Entitix
repository 2.71 s instead of 2.83 s. Three things kept it there. Matching `\bdjango\b` would have the pre-passes parse
1,221 of Saleor's modules, twice; a hint for modules that declare models, configure apps or are settings matches 115 of
its 2,907 Python files besides migrations, which are skipped unread. Python's `re` skips the
positions where a pattern cannot start only if every branch starts with a literal: the application hint took 2.6 s on
polar's 2,616 files with branches like `\bColumn`, 0.5 s without the `\b`. And a module read by both pre-passes is
parsed once.

### ADR-55: Django models are read as Django creates their tables
*Context:* Django's models said which tables a project has but not their columns, so its queries were of tables without
columns and most were not seen at all. *Decision:* a model is a class deriving from Django's `Model` through classes of
any module, or from a model of another library where it declares fields of Django; its table and columns are those
Django creates, typed as on PostgreSQL. The models of `django.contrib` are read from a source of them shipped with the
scanner, as Django 6 declares them; the settings name the user model and the key Django adds, an `AppConfig` the label
and its key. Migrations are not read. *Consequences:* a model's columns change with its code, not with its migrations,
which may lag; the bases of models from other libraries add no columns; another database names some types otherwise
(`JSONB` is `JSON` on MySQL).

### ADR-56: A table read before rows are written through an ORM is no guessed source of them
*Context:* ADR-48 keeps the rows of a table read before an ORM writes from being a flow into it, but co-occurrence
guessed that flow whenever nothing explained the write. In applications that is the rule, not the exception.
*Decision:* co-occurrence follows `carries`. *Consequences:* a table copied into another through an ORM (`for row in
A.objects.all(): B.objects.create(...)`) is only a flow where data flow follows the values.

### ADR-57: A Django query is one access, its lookups the columns that choose rows
*Context:* Django builds a query from a manager, a chain of methods and lookups (`project__owner__email`, `Q(...)`,
`order_by("-created")`) that join other tables. *Decision:* as for SQLAlchemy, the calls of a chain are one
access; keywords and `Q`s of `filter`, `exclude`, `get` and the like, and the field names of `order_by`, `values`,
`only`, `select_related` and the like, are its columns, a lookup through a relation also a read of the table it
joins. A row given to a query is a use of its key. `create`, `bulk_create` and the related managers of a row insert,
`update` and `delete` of a query are one statement and no read of their own, `save()` updates every column of a row
loaded or given (those of `update_fields`), and what is set on a new row before it is saved is inserted. In a model's
methods `self` is a row of it. *Consequences:* a query through a custom method of a manager (`Check.objects.alive()`)
is a read of the whole table; rows reached through a foreign key (`check.project.name`) are no read of its table.


## 24. Django's routes, and what its frameworks do for them

### Sources consulted

| Source | Take-away |
|---|---|
| [Django 6.1, URL dispatcher](https://docs.djangoproject.com/en/6.1/topics/http/urls/) | Resolving starts at the URLconf `ROOT_URLCONF` names, at its `urlpatterns` of `path()` and `re_path()`; `include()` takes a module's dotted path, a module or a list of patterns and hands the rest of the path to them. Dotted paths are importable names, so relative to the folder `manage.py` puts on `sys.path`. |
| [Django 6.1, Generic editing views](https://docs.djangoproject.com/en/6.1/ref/class-based-views/generic-editing/) and `django/views/generic/edit.py` | `CreateView`, `UpdateView` and `FormView` handle `GET`, `POST` and `PUT` ("PUT is a valid HTTP verb for creating (with a known URL) or editing an object", `put()` calls `post()`); `DeleteView` `GET`, `POST` and `DELETE`. `ModelFormMixin.get_form_class` uses `form_class`, else a form of `fields` of the model, and refuses both. |
| `django/forms/forms.py` (`DeclarativeFieldsMetaclass`) | A form's fields are those of its bases first: it walks `reversed(new_class.__mro__)`. |
| [Django 6.1, Custom management commands](https://docs.djangoproject.com/en/6.1/howto/custom-management-commands/) and `django/core/management/__init__.py` | A command is a module of an app's `management/commands/` defining `Command`; `find_commands` skips packages and names starting with `_`. |
| [DRF 3.18, Routers](https://www.django-rest-framework.org/api-guide/routers/) and `rest_framework/routers.py` | `SimpleRouter.routes`: `^{prefix}{trailing_slash}$` for `list` and `create`, `^{prefix}/{lookup}{trailing_slash}$` for `retrieve`, `update`, `partial_update` and `destroy`, and the routes of `@action` below either with its `url_path`; `DefaultRouter` adds an API root and format suffixes. |
| [DRF 3.18, Generic views](https://www.django-rest-framework.org/api-guide/generic-views/) and `rest_framework/{generics,mixins}.py` | `get_object()` filters `filter_queryset(get_queryset())` by `lookup_field` with the URL's `lookup_url_kwarg`; `perform_create` and `perform_update` call `serializer.save()`, `partial_update` calls `update`, `perform_destroy` deletes the row. |
| [DRF 3.18, ModelSerializer](https://www.django-rest-framework.org/api-guide/serializers/#modelserializer) and `rest_framework/serializers.py` | Without `Meta.fields`, or with `"__all__"`, the fields are `[pk] + declared + model fields + forward relations` (`get_default_field_names`); `save()` updates the instance it was given, else creates one. |
| healthchecks, NetBox, paperless-ngx, Plane, Saleor (heads of 2026-12-20) | How Django code routes. healthchecks: function views, 30 integrations each a module of its own that serves `projects/<uuid:code>/add_<name>/` (29 of them). NetBox: 146 `router.register(...)` of viewsets that share `list`, `retrieve`, `create`, `update` and `destroy` of base classes (`ExportTemplatesMixin.list` ends in `super().list(...)`), models imported with `import *` in 9 API modules, `include("dcim.urls")` relative to `netbox/`, and every route below `path(settings.BASE_PATH, include(_patterns))`. paperless-ngx: 21 viewsets on routers. Plane: 394 `as_view()` of API views with methods of their own. Saleor: one GraphQL view; its mutations are no routes. healthchecks has 16 management commands, NetBox 17, Saleor 21. |

### Verified hands-on (Django 6.1.4, Django REST framework 3.18.3)

A project of our own of two apps - a `ModelViewSet` with an `@action`, a `ReadOnlyModelViewSet` with `lookup_field`,
a `ListCreateAPIView`, an `APIView` that saves a partial serializer, an `@api_view`, function views reading
`request.POST`, `request.GET` and handing the body to a helper, a `ListView`, a `DetailView`, a `CreateView` with
`fields`, an `UpdateView` with a `form_class`, forms deriving from forms, a `ModelForm` - was resolved by Django's
own `get_resolver()`: the scanner's routes are its routes, path for path and method for method, except the format
suffix routes and the API root of the router, which serve the same data. `serializer.fields` and
`get_form_class()().fields` list the fields the scanner reads, in its order (`id, total, code, quantity, product` for
`fields = "__all__"`; `title, body` of the `form_class`). A second project puts its code below `src/` as NetBox does,
with `path(settings.BASE_PATH, include(_patterns))`, `include("inventory.api.urls")`, models re-exported with
`import *` and one mixin `list` ending in `super().list(...)` for two viewsets: Django resolves
`api/inventory/sites/` and `api/inventory/racks/`, and the two requests run `SELECT "inventory_site"."id",
"inventory_site"."name"` and `SELECT "inventory_rack"."id", "inventory_rack"."site_id", "inventory_rack"."name"` - the
columns of the flows the scanner gives (`site_id>site`). The code of the cloned projects was not run.

Measured at the heads of 2026-12-20, against the commit before, both with the parsers of tree-sitter (an operation is
a route with one of its methods):

| Repository | Served operations | Endpoint-table flows (with columns) | Entitix processes | Entitix mappings |
|---|---|---|---|---|
| healthchecks | 0 -> 224 | 2 -> 260 (18) | 92 -> 39 | 1,142 -> 302 |
| NetBox | 0 -> 934 | 0 -> 308 (139) | 317 -> 259 | 2,173 -> 3,434 |
| paperless-ngx | 0 -> 89 | 1 -> 67 (14) | 123 -> 30 | 1,967 -> 205 |
| Plane | 0 -> 705 | 36 -> 1,017 (356) | 498 -> 88 | 11,612 -> 4,128 |
| Saleor | 0 -> 7 | 14 -> 16 (0) | 631 -> 379 | 8,724 -> 4,521 |

NetBox's REST API is 856 of its 932 routes, with the paths Django serves (`/api/dcim/sites/{id}`); 875 routes know the
model of their view, and 282 run an action of the framework, 141 of them through a method all viewsets share. Only 76
of its pages are routes, the others built by `get_model_urls(...)`. Most of healthchecks' pages render templates, so
their flows have no columns. The processes that are left are what the requests do, a resource each (`Manage checks ·
healthchecks`), the management commands and the modules that work by themselves: Saleor keeps its mutations and
tasks, without the methods other mutations call (`Order fulfill` keeps `Clean input`, `Order cancel` its `Perform
mutation`), and leaves 262 modules whose every function others call - 103 data loaders, 34 utilities, 18 resolvers,
helpers. Four steps on the way were wrong and are not in the result: a handler of 137 endpoints (NetBox's `list`)
answered each with the requests of all (35,303 flows); a `queryset` of a class body skipped as lazy in every view took
NetBox's 822 reads of classes that are no views (filter sets, tables); taking every module that is no handler for one
that lends functions made Saleor 12 processes and NetBox 19; and leaving out a whole module another calls a function of
took Saleor's `Order fulfill`, `Order cancel`, `Transaction create` and seven other mutations with it.

On the FastAPI repositories little changes. The template's file is the same. In the Entitix repository 20 updates
whose handlers load their row through a helper annotated with its model (`-> Item`) are flows of data flow, of
high confidence, instead of guesses of `web.resource`; its 114 entities and 44 processes stay. polar loses 52 flows
from the path of a handler to another of the same handler (a router mounted under `/v1/checkouts` and
`/v1/checkouts/custom`) and has 167 processes instead of 104: tasks, crons, invariant checks and scripts no handler
calls; the endpoints of its back office, whose sub-application the routes of FastAPI do not follow; and a few
repositories and services whose methods are called on a local variable (`repository.get(...)`) or on the instance a
call creates (`CronRepository(session).sync(...)`), which the linker does not follow. dispatch has three processes
more, clients and plugins it loads by name.

A scan takes, median of five: Saleor 10.7 s instead of 10.5 s, NetBox 9.09 s instead of 8.00 s, Plane 6.53 s instead
of 5.81 s, healthchecks 1.95 s instead of 1.76 s; polar 17.4 s instead of 16.8 s and the Entitix repository 3.13 s
instead of 3.15 s. The time is the pre-pass, which runs before the files are read in parallel: on Plane it takes
1.28 s instead of 0.30 s, as routes need the views, serializers and forms - 365 of Plane's modules besides those of its
models, 252 of them read for `rest_framework` alone, and 203 of NetBox's. A method is walked once, and read once for the
routes that share it (NetBox's `list` serves 137); before that Plane's pre-pass took 2.18 s.

### ADR-58: Django's routes are read from its URLconfs, as Django resolves them
*Context:* Django declares routes in data - lists of patterns, includes by dotted name, routers that register
viewsets - not with decorators on the handlers. *Decision:* the URLconfs are read from `ROOT_URLCONF`, or from every
URLconf no other includes, with `ast`: `path`, `re_path`, `include` of a module, a list or a router's `urls`,
`i18n_patterns`; dotted names are modules of the repository by their ending, as `manage.py`'s folder makes them; a
prefix from the settings is empty, as `BASE_PATH` is by default. A view is a function, a class's `as_view()` or a
viewset, with the methods and actions its bases of any module give it; Django's generic views and DRF's routers
handle the methods and actions they define in Django 6.1 and DRF 3.18. *Consequences:* patterns built by functions
(`get_model_urls`) and in loops are not followed; format suffixes and a router's API root are left out; a view whose
bases are in a module the pre-pass does not read (it names neither Django nor DRF) is taken to be the framework's.

### ADR-59: What a framework does for a route is a use of the view's model
*Context:* most routes of Django REST framework and many of Django have no handler in the code base: `list`, `create`,
`UpdateView` run on the view's `queryset` or `model`, with the fields of its serializer or form. *Decision:* such an
action is an access of the model's table with the statement it runs, and a flow between the table and the endpoint
whose columns are the serializer's or form's fields, matched by name and foreign key (detector `django.view`). A
method of the code base that ends in the framework's action (`super().list(...)`) runs it on the model of each view it
serves. In a view's methods `self.get_object()` reads a row by the route's lookup, `self.get_queryset()` the table;
a `queryset` of the class body is run by the actions, not where it is written. *Consequences:* what a `get_queryset`
override or a filter backend narrows is the whole table; a field computed by a `SerializerMethodField` has no column.

### ADR-60: What a view is sent and saves is read from its forms, serializers and request
*Context:* a Django view is handed an `HttpRequest`, not a typed body: what it is sent is in the forms and serializers
it fills and the keys it reads. *Decision:* a view is sent the fields of the forms and serializers of the code base it
fills from the request (`data=` of a serializer, the first argument of a form), the keys it reads of `request.POST`,
`request.data` and `request.GET` (query parameters), and what the module functions it hands them to read, three calls
deep; it returns the serializer data it returns. `form.save()`, `serializer.save()` and `perform_create` insert, or
update where the form or serializer was given a row. *Consequences:* a key read by a function of another module, or
more than three calls deep, is not part of the request.

### ADR-61: A function annotated to return rows of a model returns rows of it
*Context:* handlers load their row through helpers (`get_check_or_404(code)`), so what they change looked like a
variable of unknown origin, and ADR-50 guessed the table of the resource. *Decision:* a top-level function annotated
`-> Check`, `Check | None`, `Optional["Check"]` or `tuple[Check, ...]` returns a row of `Check` (the first element of the
tuple); setting its attributes and saving it is an update of that table by its key. *Consequences:* a helper without
an annotation is still guessed (`web.resource`); one that returns a query of many rows is read as one row.

### ADR-62: Django's management commands run by themselves
*Context:* `manage.py <command>` runs the `Command` of an app's `management/commands/<command>.py`; nothing in the code
base calls it. *Decision:* such a module is an entry point (`Job.entry_point`), as Django finds it: not a package, not
named with a leading `_`, defining `Command`. *Consequences:* it is a process of the Entitix file even where the code
base serves an API.

### ADR-63: What a module lends is done by its callers
*Context:* ADR-51 meant to leave out "the modules that only lend functions to the handlers", but implemented it as
every module that is no handler, which left Saleor 12 processes: its mutations of GraphQL, tasks and commands are
modules no handler calls. *Decision:* the graph keeps the names of other modules each module calls (`uses`: functions,
classes, inherited methods, through re-exports) and, of those, the functions whose summaries the linker carries into
it (`calls`). The modules the handlers reach through `uses` are part of the requests: no process. Of any other module,
the functions another module of the code base calls, no test, are no step of its own: what they do is done, and
linked, where they are called. What is left of a module is its process; a class created by another module
(`AttributeCreate.Field()` of a schema) or a method a framework calls is its own. *Consequences:* a module whose
functions are called on a local variable (`repository.get(...)`) or on the instance a call creates
(`CronRepository(session).sync()`), and that no handler reaches, stays a process; a function that a lent function has
another function of its module do stays a step.

### ADR-64: What is done to an item stays with its resource
*Context:* ADR-45 made a segment below an item a resource of its own where another module serves it, so
healthchecks' integrations, each a module, made `add_slack API`, `add_github API` and the like out of
`projects/{code}/add_slack`. *Decision:* a segment that says what is done (`add_slack`, `verify`, `remove`: its first
word is a verb of a short list) stays with its item, unless a collection follows it (`export/templates`); a segment
another module serves is a resource when it names rows (`members`) or the module serves nothing else
(`teams/{id}/dashboard`), not when a module of many pages serves it (`checks/{code}/name`).
*Consequences:* a resource named by a verb and served alone (`teams/{id}/import`) is a resource only where
rows follow it.

## 25. Express's routes

### Sources consulted

| Source | Take-away |
|---|---|
| `express` 5.3.0, `lib/application.js` (`app.use`) | The first argument is the path unless it, or the first element of an array, is a function; every function after it, arrays flattened, is mounted under it. |
| `router` 2.3.0, `index.js` | `router.route(path)` returns a route whose verbs chain; `router[method]` is `this.route(path)[method](...)` and returns the router; `all` answers every method; `listRoutes()` lists paths, methods and mounted routers. |
| node-express-boilerplate, node-express-realworld-example-app, NodeBB, directus, Flowise (heads of 2026-12-21) | How Express code routes. Handlers are wrapped (`catchAsync(async (req, res) => ...)`), named in controllers and bound; NodeBB hands `app` and an object of controllers from function to function and sets the members of `module.exports` one by one; Flowise mounts its routers with 71 calls in one index. |

### Verified hands-on (Express 5.3.0, router 2.3.0)

A project of our own - nested routers, a mount behind middleware, two paths for one router, a prefix from a constant, a
router factory, a module that is given `app`, `route().get().post()`, `all`, wrapped handlers, controllers - was listed by
Express's own `listRoutes()`: the scanner's 24 operations are Express's, path for path and method for method (`all`
counted as five methods, without the `HEAD` Express adds to `GET`). The code of the cloned projects was not run.

Measured against 0.4.0, both with the parsers of tree-sitter:

| Repository | Served operations | With their handler | Plain `endpoint.js` findings |
|---|---|---|---|
| node-express-boilerplate | 0 -> 15 | 13 | 14 -> 2 |
| node-express-realworld-example-app | 0 -> 20 | 20 | 20 -> 0 |
| NodeBB | 0 -> 78 | 77 | 118 -> 50 |
| directus | 0 -> 273 | 273 | 328 -> 14 |
| Flowise | 0 -> 326 | 325 | 399 -> 7 |

None of them gains a flow between an endpoint and a table: their handlers call services of other modules, which query
through Prisma, Mongoose, TypeORM or query builders. In the project above, whose handlers run SQL, all ten are there. So
the ORMs of JavaScript and its calls across modules are what is missing next.

One step on the way was wrong and is not in the result: following ids into `DELETE ... WHERE id IN (${ids})` gave
Flowise's migrations 202 flows between tables that exchange nothing; 30 are left. The collector takes 0.9 s on directus
and on Flowise; it took 4.5 s while it built a code model of every module it read. A scan of directus takes about 9.5 s
instead of 8.2 s (two runs each).

Before the release the whole scanner was run on 18 repositories no measurement had used, cloned for it: Unleash, wiki.js,
actual, uptime-kuma, cypress-realworld-app, 5e-srd-api, express, mealie, redash, django-oscar, telemetry-airflow,
ol-data-platform, dbt_shopify, terraform-google-bigquery, mall, memos, eShop and monica. That found what the five above had not:
one identity for all routers a factory makes (1,092 routes of 5e-srd-api instead of 136), an evaluation of parameters given
to each other that did not end (actual), and, in 0.4.0 already, 14 files lost to errors inside sqlglot or to a Dagster
asset with an unknown key, two files of directus lost to an address with an index in it (`${apis[0].port}`), and an order
of columns that changed with every run. All output files of the 23 repositories are now the same without a cache, with
one and with another hash seed. Of the 136 routes of 5e-srd-api 90 are listed: `/api/2014` and `/api/2024` are both
`/api/{id}`, as a number in a path is an id. Registrations counted with a regular
expression in the files that name Express are all explained: 68 of actual, 38 of uptime-kuma, 34 of
cypress-realworld-app, 273 of directus, 180 of Flowise; NodeBB's two missing ones are in a loop. Unleash wraps Express in
a `Controller` with a `route({ method, path, handler })` of its own, which is not followed.

### ADR-65: Routers are values, followed from the modules that name Express
*Context:* Express has no declarations: a route is a call on an object that another module mounts, and its handler is a
value too. *Decision:* the pre-pass evaluates expressions as far as they lead to a router or a function, on the syntax
trees of tree-sitter. A parameter is a router of its own, mounted without a prefix on each router it is given; one nothing
is known to be given to has no routes. Each call of a function, and each `new` of a class, that creates a router makes
another one, which has the routes registered inside and its own. A handler that is another function in each call is unknown. A handler is the function a wrapper is given, not what the wrapper returns.
Applications of tests are left out. *Consequences:* routes registered in loops or by helpers of the code base are not
found, and stay findings of `endpoint.js`; without the grammar of tree-sitter there are no routes.

### ADR-66: A handler answers with a call
*Context:* data flow knows what a function returns; an Express handler calls `res.json(rows)`, often in a callback.
*Decision:* such calls write to the endpoints of the handler, unless they refuse (`res.status(404).json(...)`). The
parameters of a callback are the result of the call it is given to (`(err, rows) => ...`), or what `then` and `map` are
called on. *Consequences:* a response sent by a helper (`sendOk(res, rows)`) of another module is not seen.

### ADR-67: Rows that choose what is deleted are no source
*Context:* `DELETE FROM posts WHERE user_id IN (${ids})` depends on the rows of `users`, but copies nothing of them.
*Decision:* a delete has no table as its source, in any language; the request that names the row stays one.
*Consequences:* the dependency is not in the graph, only both accesses are.

### ADR-68: OpenLineage is the one format for other tools
*Context:* the Entitix export was a format only Entitix read, and it decided in the scanner how Entitix groups and names
things; the OpenLineage events lacked what it was built from. *Decision:* the events carry it in custom facets
(evidence of jobs, declarations and keys of datasets, areas), and Entitix builds its data models from them. `uses` of a job
skips modules without data, so that no event is needed for them. *Consequences:* on the scanner, the Entitix repository
and the sample repository both routes give the same entities, columns, processes and mappings, and the events add foreign
keys. Tools that do not know the facets ignore them. The export stays for one version.
