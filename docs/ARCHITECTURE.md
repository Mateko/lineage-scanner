# Architecture

`lineage-scanner` is a hexagonal ("ports and adapters") application. A small, framework-free **domain**
sits in the middle; everything that knows about a file format, a parser or an output format is an adapter
behind a port. Dependencies point inwards only.

```mermaid
flowchart TB
  subgraph Adapters_in["Driving adapters"]
    CLI[cli/app.py<br/>Typer]
    API[lineage_scanner.scan()]
  end
  subgraph App["Application"]
    SC[pipeline.Scanner<br/>facade + process pool]
    COL[schemas.SchemaCollector<br/>pre-pass]
    MI[ModuleIndex<br/>TerraformIndex<br/>DagsterIndex<br/>pre-pass]
    REG[extractors.registry<br/>composition root]
    LNK[CrossModuleLinker<br/>post-pass]
    CA[cache.ScanCache<br/>incremental]
  end
  subgraph Ports["Ports"]
    EXT[[Extractor]]
    FE[[Frontend]]
    SP[[SchemaProvider]]
    EXP[[Exporter]]
  end
  subgraph Domain["Domain (pure)"]
    M[models: Dataset, Job, Access, Flow, ColumnMapping]
    N[naming: DatasetResolver<br/>cloud: ARN / provider naming]
    RD[redaction]
    G[LineageGraph / Builder]
  end
  subgraph Adapters_out["Driven adapters"]
    X1[Code / SQL / Notebook / Config / ApiSpec / Terraform / Shell extractors]
    X2[python-ast / tree-sitter / lexical frontends]
    X3[JSON / OpenLineage / HTML / Mermaid / DOT / CSV / Markdown /<br/>Entitix import file]
    X4[SQL DDL / dbt properties / dbt project artifacts + seeds /<br/>tables declared as infrastructure / ORM models]
    X5[(SQLite cache store)]
  end
  CLI --> SC
  API --> SC
  SC --> COL --> SP
  SC --> MI
  SC --> LNK
  SC --> CA --> X5
  X4 -.implements.-> SP
  SC --> REG --> EXT
  X1 -.implements.-> EXT
  X2 -.implements.-> FE
  X3 -.implements.-> EXP
  EXT --> Domain
  SC --> G
  CLI --> EXP
```

## Layers

| Layer | Package | Depends on | Responsibility |
|---|---|---|---|
| Domain | `domain/` | stdlib, networkx | Immutable value objects, dataset naming, secret redaction, graph aggregate and traversal |
| Analysis | `analysis/` | domain, sqlglot, (tree-sitter) | Language frontends, rule engine, SQL lineage and schema catalog, literal classification, data-flow and cross-module linking |
| Schemas | `schemas/` | analysis, discovery | Learn table schemas from repository files and schema documents before extraction |
| Extraction | `extractors/` | analysis, domain | Map a file family to accesses/flows; registry wires shared services |
| Cache | `cache/` | analysis, schemas, domain | Content-addressed per-file results with verifying dependency traces, cached schema catalog, SQLite store, safe codec |
| Application | `pipeline/` | cache, schemas, extractors, discovery, domain | Orchestrate discovery -> schema pre-pass + module index -> parallel (incremental) extraction -> cross-module linking -> graph |
| Presentation | `exporters/`, `cli/` | domain | Render graphs, user interface |

## Design patterns and principles

| Pattern | Where | Why |
|---|---|---|
| Hexagonal architecture | whole project | Parsers and formats change; the domain does not |
| Value objects (frozen, slotted dataclasses) | `domain/models.py` | Hashable, de-duplicable, safe to share across processes |
| Strategy | `Frontend`, `Exporter`, `SchemaProvider`, `ModeStrategy`, `ValueFilter`, `Interpreter` | Interchangeable algorithms chosen at runtime |
| Adapter | tree-sitter / lexical / `ast` frontends -> `CodeModel` | One downstream analysis for every language |
| Chain of responsibility | `ExtractorRegistry.select`, `ConfigFileExtractor.interpreters` | The most specific extractor (OpenAPI before generic YAML) / document interpreter (CloudFormation before Kubernetes before Kafka Connect) wins |
| Table-driven dispatch | `_STORES` / `_HANDLERS` (CloudFormation, Kubernetes, Terraform), `_HANDLERS` (Kafka Connect), `_ARN_RESOURCES`, `_TERRAFORM_TABLES` | A resource type, operator or connector class is a table row; specialised handlers only where semantics differ |
| Interpreter / data-driven rules | `CallRule` + `RuleEngine` | New libraries are data, not code (Open/Closed) |
| Facade | `Scanner`, `lineage_scanner.scan()` | One call hides discovery, pooling and graph building |
| Builder | `LineageGraphBuilder`, `SchemaCatalogBuilder` | Incremental merge, de-duplication, inference before freezing into an immutable aggregate |
| Composition root / DI | `extractors.registry.build_context` | Services created once and injected - easy to test or replace |
| Plugin (entry points) | rules, extractors, exporters, schema providers | Extension without forking |
| Proxy | `TracedCatalog`, `TracedModules`, `TracedTerraform`, `TracedDagster`, `TracedApplication` | Record the repository facts each file consults (relations, imports, Terraform symbols and module instances, Dagster asset storage, ORM models and routes) without the analyzers knowing |
| Parameter object | `facts.RepositoryFacts` | The facts computed before extraction travel together (composition root, worker pool, cache verification) |
| Interpreter (language) | `analysis/iac/hcl.py` + `terraform.Evaluator` | A tolerant recursive-descent parser builds an AST; evaluation is a separate, total function (unknown values never raise) |
| Repository | `cache.store.CacheStore` | Persistence behind a small interface; failures degrade to "no cache" |
| Compositional analysis (map / reduce) | `DataflowAnalyzer` -> `ModuleLinkage` -> `CrossModuleLinker` | Files stay independent (parallel, cacheable); facts spanning files are resolved once, in the parent process |

SOLID in practice: every extractor/exporter has a single reason to change; adding rules or formats never
edits the engine; extractors depend on the `ExtractionContext` abstraction; ports are narrow (`supports` /
`extract`, `parse`, `render`).

## Domain model

```mermaid
classDiagram
  class Dataset { namespace; name; kind; id() }
  class Job { namespace; name; language; path; parent; upstream }
  class Access { dataset; mode; job; location; detector; confidence; evidence; attributes }
  class Flow { source; target; job; location; detector; confidence; columns }
  class ColumnMapping { target_column; source_column; transformation; is_dataset_level }
  class DatasetSchema { dataset; fields; source; detector; merged() }
  class SchemaField { name; data_type; nullable; primary_key; description; completed() }
  Access --> Dataset
  Access --> Job
  Flow --> Dataset : source
  Flow --> Dataset : target
  Flow --> ColumnMapping
  DatasetSchema --> Dataset
  DatasetSchema --> SchemaField
```

* `Dataset` identity is `(namespace, name)` only - the same S3 object seen by Terraform and by Python collapses
  into one node regardless of the `kind` each detector assigned.
* `Access.mode` is `read`, `write`, `read_write` or `reference` (declared but not exercised: configs, IaC,
  connection objects).
* A `Job` is a source file, or a task an orchestrator runs from one: `dag_id.task_id` with `path` (the file),
  `parent` (the DAG job) and `upstream` (the tasks it runs after); these three fields do not take part in
  identity. Functions/cells are recorded in `Access.attributes["scope"|"cell"]`.
* `Access.attributes["unit"]` names the resource, connector or Kubernetes object an access belongs to inside a
  larger document; co-occurrence inference pairs reads and writes per `(job, unit)` only.
* `domain/cloud.py` is the single place that names cloud datasets: Terraform resources, CloudFormation and
  Kubernetes resources, ARNs and SQS queue URLs all go through `cloud_dataset(system, name, kind)`, so one
  queue declared in three tools is one node.
* `domain/linkage.py` holds the symbolic, picklable per-module summaries (`ModuleLinkage`, `FunctionSummary`,
  `TemplateAccess`, `LinkCall` and the symbols `ParamRef`, `CallRef`, `AccessRef`) that workers return next to
  their results.
* `ColumnMapping.transformation` is an OpenLineage subtype; `TransformationType.lineage_type` gives `DIRECT` or
  `INDIRECT`. A mapping whose `target_column` is `DATASET_LEVEL` (empty) affects the whole target (filters,
  joins, grouping, sorting) and maps onto the facet's `dataset` list.
* A `DatasetSchema` is what a schema declares about a dataset's fields: the columns of a table, the attributes of
  an API endpoint or a message. `SchemaField.completed` fills what a field leaves unsaid from another declaration
  of it, and `merge_fields` completes a list of fields with another one, so declarations of one dataset in several
  sources add up; `LineageGraph.schemas` holds one per dataset (ADR-37).

## Code analysis pipeline

1. **Frontend** (`analysis/code/frontends`) produces a `CodeModel`: call sites with arguments (resolved values,
   keywords, list values, referenced names, nested call ids), assignments, returns, function definitions and
   string literals, all stamped with an evaluation-order id.
   * `python_ast` - import aliases, instance tracking, constant propagation, two-pass parameter constants.
   * `treesitter` - grammar-agnostic walker: call = node with an `arguments` child; assignment = node with
     `name|left|pattern` and `value|right`; composite literals (`pkg.Type{Field: v}`) are calls.
   * `lexical` - regex lexer with per-language `SyntaxProfile` (comments, strings, interpolation), call frames,
     fluent chains, generic calls, constants, wrappers (`Paths.get`, `URI.create`, `Arrays.asList`), Go struct
     literals and assignments inside callbacks.
2. **RuleEngine** indexes rules by the last callee segment, evaluates the highest-priority tier that yields a
   target, resolves templates (`"s3://{Bucket}/{Key|1}"`) and the access mode.
3. **SQL** found in arguments goes through `SqlLineageMapper` -> `SqlAnalyzer` (sqlglot): statement splitting
   with line numbers, dialect fallbacks, shape per statement type, column lineage via `ColumnLineageResolver`
   (see below), regex fallback.
4. **LiteralClassifier** reports unconsumed literals that are URIs, connection strings, SQL or data paths.
5. **DataflowAnalyzer** propagates taint (sets of datasets and symbolic parameters) through events; function
   summaries (`returns`, `writes depending on params`) are iterated to a fixpoint, giving inter-procedural
   flows within a module. Calls that both read and write (`upload_file`, `aws s3 cp`) produce direct flows.
   For Python modules of the project it also exports a `ModuleLinkage` (see below).
6. **CrossModuleLinker** (after extraction, in the parent process) resolves the linkages of all modules.
7. **Airflow attribution** (`analysis/code/airflow.py`, Python files mentioning `airflow`): `parse_dags` finds
   DAG scopes (`with DAG(...)`, `dag = DAG(...)` plus `dag=dag` operators, `@dag`, `@asset`), their tasks with
   source spans (operator call, `python_callable` body, `@task` body; `TaskGroup` prefixes) and dependencies
   (`>>`/`<<` evaluate to the right operand; `chain`, `cross_downstream`, `set_*`, TaskFlow arguments; a group
   stands for its first tasks downstream and its last tasks upstream). `attribute_tasks` moves every access,
   flow and cross-module call site to the job of the innermost span containing its line and adds declared
   inlets/outlets/schedules (`airflow.inlet|outlet|schedule`, inlet -> outlet flows at medium confidence).
8. **LineageGraphBuilder** merges results, unions column mappings of duplicate flows and (optionally) infers
   low-confidence co-occurrence flows for writes that nothing explained, skipping large modules and, as
   `carries` says, tables read before rows are written through an ORM.

## Workflows in code

The Python frontend parses the workflows a module defines - Airflow DAGs (`airflow.py`), Dagster assets and op
jobs (`dagster.py`), Prefect flows (`prefect.py`) - into one model (`orchestration.py`): `Dag`s of `Task`s with
source spans, upstream tasks and declared input / output assets. After code analysis, `attribute_tasks` moves each
access and flow to the innermost task span containing its line (else the workflow, else the file) and records the
declared assets; jobs are `<workflow>.<task>` with the workflow as parent. Factories (loops, DAG-building
functions) are unrolled by a small evaluator before tasks are collected.

Where a Dagster asset is stored is a repository fact (`dagster_io.DagsterIndex`, built in the pre-pass from the
Python files mentioning `dagster`): `asset_outputs` lists each asset key with its `io_manager_key`, metadata
schema and whether it returns a value; a small total evaluator computes the `resources` of every `Definitions` /
`with_resources` across modules (constants, imports of project modules read on demand, `EnvVar` / `os.getenv`,
`.configured`), keeping the alternatives of environment-selected dictionaries as labelled variants. A table of IO
managers (`UPathIOManager` and `DbIOManager` families, plus project subclasses) turns a bound resource and an asset
key into a dataset. Before attribution, `with_storage` swaps the logical `dagster://<key>` references of a file's
assets for the stored datasets (`AssetRef.dataset`, `variants`), so outlets, inlets and `deps` of every file name
the same dataset; the index is queried per `(key, path)` and the cache traces the answers.

The revisions of an Alembic environment (`alembic.py`) are the tasks of one workflow, upstream of each other as
`down_revision` says and titled with their messages. They are lineage like any other, but no process of the Entitix file.

## Web applications

What a handler does with tables is written in two vocabularies that span modules - the models of an ORM and the
prefixes routers are mounted under -, so both are a repository fact: `application.ApplicationIndex`, built in the
pre-pass with `ast` from the Python files that mention them. `model(name, importer)` answers which table and columns a name
stands for, through the packages that re-export it; `routes(module)` the routes its functions handle, their paths
composed from every router above them, and the parameters that carry the request (no `Depends(...)`, no session, no
`Annotated[..., Depends(...)]` alias of another module).

A dependency may give the handler a row (`user: User = Depends(get_current_user)`). `dependencies.returned_rows` reads
from the handler what of it is returned: whole, through a constructor, a dict, a variable or `model_validate`. The route
carries the columns, so the flow (detector `web.dependency`) has them from the code and `exchange` guesses none. Rows that
are compared, or given to a query or a function, make no flow: nearly every handler is given the current user.

`declarations.Declarations` is what both pre-passes look names up in: what modules declare (classes, models, routers,
payload models) by qualified name, found by the name a module uses - through its imports, the packages that re-export it,
and, where a package imports with `*`, the one declaration of that name in its modules. Classes are found by walking
statements only (`modules.statements`), not every node of a tree; imports are read the same way. A module the schema
and application pre-passes both read is parsed once per scan (`declarations.shared_parses`).

```mermaid
flowchart LR
  P[Python, JS, TS files] --> AI[ApplicationIndex<br/>models + routes]
  AI --> OI[OrmInterpreter<br/>queries, rows, statements]
  OI -- accesses --> DF[DataflowAnalyzer]
  AI -- handlers --> DF
  DF -- summaries --> L[CrossModuleLinker]
  DF & L --> F[endpoint to table<br/>table to endpoint]
```

* **`orm.OrmInterpreter`** walks the events of a module in evaluation order and tracks which calls and names stand for
  a query or for rows of a model. One query is one access, completed by all that builds it: `columns` are the
  selected ones or the attributes read from its rows, `condition_columns` what chooses them; rows handed on as a
  whole list no columns. Inserts, updates and deletes are accesses with their `statement` and the columns they set.
  Calls it explains are not given to the rule engine, which would see a query of unknown text in `db.query(...)`.
  Django's queries start at a manager (`Check.objects`), a related manager of a row (`check.ping_set`, `order.tags`)
  or `get_object_or_404`; their lookups (`project__owner`, `Q(...)`, `"-created"`) are the columns that choose rows,
  of the tables they join too, and a row given to a query is its key. Their accesses have the detector `django.orm`.
* **`dataflow`** treats a handler as code that reads its endpoint (the request parameters) and writes it (what it
  returns). Filter arguments choose rows and are no data of the result, so of their taint only parameters and
  endpoints pass a query. What a handler returns is data of the endpoint for `GET`, and for `POST` only when it
  changes nothing (a search): a change that returns the changed row reads nothing for the caller. A function that
  handles several endpoints (a router mounted twice, a method all viewsets share) answers each with its own request
  only. Handlers that call services in other modules are linked like any other function; what a module calls of others
  is kept for the exporters (`LineageGraph.uses`, and `calls` of the functions whose summaries the linker carries).

### Django's routes

`django_routes` reads the URLconfs of a Django project from `ROOT_URLCONF`, or from every URLconf no other includes:
`path`, `re_path`, `include` of a module, a list or a router's `urls`, `i18n_patterns`, the names of `include` and of
the settings relative to the folder of `manage.py` (`include("dcim.urls")` of `netbox/dcim/urls.py`, through
`ModuleIndex.resolve_module`). A view is a function, a class's `as_view()` or a viewset a router registers; `_View`
walks its bases across modules for its methods, its `@action`s, the classes of the frameworks it derives from and
attributes such as `queryset`, `serializer_class`, `lookup_field`, `form_class` (ADR-58). A `Route` (`route.py`) holds,
besides the path, methods and fields, the model of the view, the statement of an action the framework does (`list`:
`SELECT`, `perform_create`: `INSERT`, `UpdateView`: `UPDATE`; also where a method of the code base delegates to it
with `super().list(...)`) and the `Save`s of the forms and serializers a method fills from the request (ADR-59,
ADR-60). `_payload` reads what a method is sent and returns: forms and serializers it fills, keys of `request.POST`,
`request.data`, `request.GET`, Pydantic models it validates, and the module functions it hands the request to. Routes
share methods (NetBox's one `list` serves 137), so a method is read once per serializer and a function walked once.

`analyzer._generic_action` and `_saved` turn an action and a save into an access of the model's table and a flow with
explicit column mappings (`_Copy`, detector `django.view`): the serializer's or form's fields are the endpoint's,
matched to the columns by name and foreign key (`product_id>product`). `_views` tells `orm.OrmInterpreter` the model of
each view (`View`) so that `self.get_object()` is a read by the column the route's last parameter names, and
`self.get_queryset()` a read of the table; a class-body `queryset` of a view whose actions the framework does is run by
those actions, not where it is written. `ApplicationIndex.returned` names the functions annotated to return rows of a
model (`-> Check`, `Check | None`, `tuple[Check, bool]`), so their results are rows the caller reads and saves (ADR-61).
Management commands are entry points (`frontends.python_ast._is_command`, ADR-62).
* **`domain.linkage.carries`** keeps rows written through an ORM from being copies of the rows read before them in the
  same function: between two tables only SQL says so. Co-occurrence inference follows it too (ADR-56).

### Express's routes

`express_routes` evaluates the values routes are made of: a `_Router` is known by the call that creates it or by the
parameter that is given one, and is followed through `require` and `import`, exports and re-exports, variables, members
of objects, classes and instances, and what functions return. Reading starts at the modules that name `express` and loads
others when a router, a mount or a handler leads there. Mounts are collected first; handlers are resolved when it is known
what the parameters around them are given (ADR-65). `frontends.treesitter.SyntaxTree.scope` names the scope of a handler
as the frontend does, so a `Route` and the `FunctionDef` of the code model are the same function.

Handlers answer with a call, not a `return`: `Route.reply` is the parameter they answer with (`res`), and the analyzer
gives `ApplicationContext.replies` the calls of `res.json(...)` and `res.send(...)` that write to the endpoint (ADR-66).
`ApplicationIndex.registered` holds the lines a route or a mount explains, where the rule `endpoint.js` is silent.

### Fields and columns

* **`payload_models`** reads what a handler returns and is sent: the fields of Pydantic models, inherited and through other
  modules, typed as their framework documents them in OpenAPI (`Optional[datetime]`: a nullable `timestamp`), or the keys of
  the dictionaries it returns. A page (`items`, `total`) is the items it carries. The route holds them
  (`Route.request`, `Route.response`), and they are a schema of the endpoint like those of a specification.
* **`exchange.with_exchanged_columns`** runs on the linked graph, after the schemas are attached: it gives a flow between
  an endpoint and a table its columns (ADR-50). Data flow has shown that rows get there; names say which column is
  which field. Tables that exchange nothing keep their flow without columns. A `PUT` or `DELETE` of one item whose handler
  does not show its table changes the one its resource is created in (detector `web.resource`, medium confidence).

## Document interpreters

`ConfigFileExtractor` loads YAML (keeping unknown local tags such as `!Ref` as `Tagged` nodes), JSON, TOML, INI
and `.properties` documents and offers each document to its interpreters (`extractors/manifests/`), first
match wins:

```mermaid
flowchart LR
  DOC[(document)] --> CF{CloudFormation?}
  CF -- yes --> T[_Template<br/>render intrinsics,<br/>physical names] --> H1[_STORES / _HANDLERS]
  CF -- no --> K8{apiVersion + kind<br/>of a known operator?}
  K8 -- yes --> H2[_Resource<br/>ACK / Crossplane / KCC / Strimzi / CNPG]
  K8 -- no --> KC{connector.class?}
  KC -- yes --> H3[Kafka Connect<br/>topics, routing, sinks]
  KC -- no --> SF{StartAt + States?}
  SF -- yes --> H4[Step Functions<br/>task jobs, integrations]
  SF -- no --> DF{dag-factory YAML?}
  DF -- yes --> H5[Airflow tasks<br/>operator calls via the rule engine]
  DF -- no --> CO{compose / dbt?}
  H1 & H2 & H3 & CO --> P[remaining Parts] --> GEN[generic key/value analysis]
```

An interpreter records what it understands through `Findings` (`access`, `transfer` = read + write + flow,
`sql` with an explicit SQL system such as `glue` for Athena or `bigquery` for BigQuery jobs) and returns
`Part`s - the nodes it did not consume, each with an optional unit - which the generic analysis still walks.
Unknown CloudFormation resource types therefore keep the old behaviour (URIs, `table:`/`bucket:` keys), now
scoped to their logical id. CloudFormation values are rendered before analysis: `Ref` to parameters (defaults),
pseudo parameters and resources (physical name, else the logical id), `Fn::GetAtt`, `Fn::Sub`, `Fn::Join`,
`Fn::Select`, `Fn::FindInMap`, `Fn::ImportValue` and the first branch of `Fn::If`.

Interpreters may also attribute findings to orchestrated jobs (`Findings.job`): a Step Functions definition -
standalone, inside a CloudFormation / SAM template, or in Terraform - becomes a parent job and one job per task
state, with upstream states computed over the state graph (`Choice`, `Parallel` branches, `Map` iterators and
`Catch` transitions are traversed; only task states are jobs). Service integrations are a dispatch table keyed by
`(service, action)`, the same for optimized (`arn:aws:states:::sns:publish`) and AWS SDK
(`arn:aws:states:::aws-sdk:sns:publish`) resources. DMS endpoints are normalised from either syntax (keys compared
case- and underscore-insensitively), so one `replicate()` serves CloudFormation and Terraform. Documents that point
at other files (SAM `DefinitionUri`) read them through `RepositoryFacts.files`, which the cache traces like any
other fact.

Kafka Connect connectors are analysed the same way whether they come from a REST JSON payload, a
`.properties` file or a Strimzi `KafkaConnector` (the Kubernetes interpreter delegates to
`kafka_connect.analyze`). Topic names follow each connector's naming strategy (Debezium
`<prefix>.<schema>.<table>`, MirrorMaker `<alias>.<topic>`, JDBC `<prefix><table>`); `RegexRouter` and
`ByLogicalTableRouter` are applied, any other routing transform lowers confidence to medium.

## Infrastructure as code

`analysis/iac/` holds what extractors and schema providers share about infrastructure formats, free of any
extraction concern:

* `hcl.py` - HCL native syntax: a regex-driven lexer (templates and heredocs lexed recursively, so
  interpolations may nest quotes) and a recursive-descent parser with precedence climbing. It never raises:
  an unreadable expression becomes `Raw`, a malformed line is skipped up to a bracket-matched line end.
* `terraform.py` - evaluation. A module is a directory; `TerraformIndex` holds the sources of every module and
  the call graph of local `module` sources, and evaluates symbols per `ModuleInstance` - a root module, or one
  instance of a call (`module.lake["eu"]` below `envs/prod`) whose variables are the call's arguments,
  converted to their types (`optional()` defaults) - the first time one is asked for, once per process.
  `instances(directory)` evaluates only the calls on paths from root modules to that directory; an instance
  key from a trace is resolved by following its address. `Evaluator` resolves references through the index,
  binds `each` / `count` / for-expression and splat variables, and implements the common built-in functions;
  file functions read through the index, confined to the repository. Unknown values are `Unknown(label)` and
  render as `{label}`, the dataset placeholder convention, so a name like `raw-{var.env}` stays visible.
* `cloudformation.py` - intrinsic functions and physical names (`CloudFormationTemplate`); the interpreter in
  `extractors/manifests` extends it with what it records.
* `tables.py` - `TableDefinition` (system, name, columns, view SQL and dialect, external locations) read from
  CloudFormation, Kubernetes resources and Terraform resources.

```mermaid
flowchart LR
  TF[.tf / .tfvars] --> IDX[TerraformIndex<br/>lazy, per module]
  TF --> P[hcl.parse] --> EV[Evaluator] --> R[resources: instances]
  IDX --> EV
  YML[CloudFormation / K8s YAML, JSON] --> TD
  R --> TD[TableDefinition]
  TD -->|columns, view definitions| SP[InfrastructureSchemaProvider] --> CAT[(SchemaCatalog)]
  TD -->|view SQL, locations| EX[Terraform extractor /<br/>CloudFormation, K8s interpreters] --> L[accesses, flows]
```

A view's query is mapped as `CREATE VIEW <name> AS <query>` (`SqlLineageMapper.map_derived`), which gives it
table and column lineage through the regular SQL path; the prefix shares the query's first line, so statement
lines still point into the heredoc or YAML block. SQL whose engine is known (BigQuery, Athena, Snowflake,
Databricks, Redshift) is parsed in that dialect first.

## Schema pre-pass and column lineage

```mermaid
flowchart LR
  F[discovered files] --> P{SchemaProviders<br/>that support the file}
  S[--schema files] --> R[read_schema_file]
  P -->|relations| B[SchemaCatalogBuilder]
  R --> B
  P -->|definitions: CTAS, views, dbt models| T[topological order]
  T -->|output columns via qualify| B
  B --> C[(SchemaCatalog<br/>immutable, picklable)]
  C --> W[SqlAnalyzer in every worker]
```

1. **Collect.** `SqlSchemaProvider` (DDL column lists; CTAS/views/dbt models as *definitions*),
   `DbtPropertiesProvider` (`schema.yml`), `DbtProjectProvider` (`target/catalog.json`, `manifest.json` and
   seed CSV headers next to a `dbt_project.yml` - `target/` itself is not scanned), `InfrastructureSchemaProvider`
   (tables and views declared in Terraform, CloudFormation and Kubernetes manifests), `OrmSchemaProvider`
   (SQLAlchemy, SQLModel and Django models and `Table` objects, read with `ast`: ADR-42, ADR-54, ADR-55) and explicit
   schema files. A model inherits columns from classes of other modules, so the ORM provider reads all of its files at
   its first `collect` - not in `prepare`, which also runs when only the key of a cached catalog is computed. Its
   Django models come with those of `django.contrib` (`schemas/orm/django.BUILTINS`, the source of the models Django
   declares), and the settings and `AppConfig`s say their labels, their keys and the user model. A provider of the
   files of a language sets a `hint`, a pattern of what a file holds for it (`Column(` / `Table(`): the collector
   gives it only the files that match, so the other Python files are no input of the catalog and editing them
   keeps the cached catalog.
   Every provider is first `prepare`d with all the files it supports, for formats whose files depend on each
   other: the infrastructure provider builds the repository's Terraform index, so a child module's tables are
   declared once per call instance, named by the call's arguments. Each relation carries a `SchemaOrigin`; the most trustworthy one wins (catalog > declared > inferred >
   documented), independent of file order.
2. **Resolve.** Definitions are processed in dependency order (`graphlib`), each one's output columns computed
   with the catalog built so far, so `SELECT *` expands through chains of views and models. A few extra passes
   cover dependencies that only match after name normalisation.
3. **Details.** A `RelationSchema` carries `fields` (`SchemaField`s) next to its column names: types, nullability,
   primary keys and descriptions as DDL (`_declared_fields` reads sqlglot's `ColumnDef`s and table-level
   `PRIMARY KEY`s), dbt artifacts and properties, mapping files, `information_schema` and infrastructure tables
   (`TableDefinition.fields`) write them. When a less trusted relation of a known table is added, it does not
   replace the columns but completes their details, so the catalog unites what every source says about a column.
   Details do not enter the catalog's fingerprint: they change no lineage, so no cached result. After the scan,
   `SchemaCatalog.dataset_schemas` gives the tables of the graph their fields (`LineageGraph.with_schemas`).
4. **Look up.** Names match exactly, then by a *unique* suffix. For each query, `sqlglot_mapping` builds a
   sqlglot schema keyed by the table names *as written in the query*, padded with a placeholder to a uniform
   depth (sqlglot rejects mixed `t` / `db.t` nesting); columns the query qualifies with a table's alias are
   added, which completes partial (documented) schemas.

`ColumnLineageResolver` qualifies a query once and reuses the scope tree:

* **DIRECT** - `sqlglot.lineage` paths from each output column to base-table columns, classified
  `IDENTITY` / `TRANSFORMATION` / `AGGREGATION` (navigation window functions such as `LAG` are not
  aggregations, although sqlglot models them as `AggFunc`).
* **Per-column INDIRECT** - along each path, the referenced column's occurrences inside the parent expression
  are inspected; if *all* of them sit in a `CASE`/`IF` condition or an aggregate `FILTER` (`CONDITIONAL`), or
  in a window `PARTITION BY`/`ORDER BY` (`WINDOW`), the path is indirect. A column used as a value anywhere
  stays direct.
* **Dataset-level INDIRECT** - for every scope (CTEs and subqueries included): `WHERE`/`HAVING`/`QUALIFY`
  (`FILTER`), `JOIN ... ON` (`JOIN`), `GROUP BY` and `ORDER BY`, plus the projections of subqueries used in
  those clauses. Columns are traced through CTEs/derived tables to base tables; correlated references resolve
  in enclosing scopes.
* **DML** - `MERGE` `WHEN` branches and `UPDATE ... SET` lists are rewritten into synthetic `SELECT`s
  (`<value> AS <column> FROM <source> JOIN <target> ON <cond> WHERE <when-cond>`), so the same resolver handles
  them.
* **Fallbacks** - sqlglot refuses to guess on ambiguous names without schemas; the resolver retries with
  innermost-scope qualification of single-source subqueries, then without alias-reference expansion, then
  without schemas.

## Cross-module linking

```mermaid
flowchart LR
  F[Python files] --> MI[ModuleIndex<br/>dotted names + suffixes]
  MI --> W1[worker: dataflow] & W2[worker: dataflow]
  W1 & W2 -- ModuleLinkage --> L[CrossModuleLinker]
  L --> CG[call graph SCCs<br/>callees first]
  CG --> ES[effective summaries<br/>in own parameters]
  ES --> CS[instantiate at call sites]
  CS -- concrete --> OUT[accesses + flows<br/>at the caller]
  CS -- still parametric --> ES
```

* **Symbols.** A file cannot know what `quant.lake.load(...)` returns or what `path` names inside
  `def save(df, path)`. The dataflow keeps such values symbolic: `CallRef(call)` for the result of a call into
  another project module, `ParamRef(function, name)` for a parameter, `AccessRef(template, calls)` for a read
  whose dataset is named by parameters (seen through a chain of local calls). Placeholder datasets of such
  reads (`warehouse://{table}`) are replaced by their `AccessRef` in exports.
* **Templates.** A rule match whose target is a parameter (`df.to_parquet(path)`) or a template over
  parameters (`f"s3://lake/{table}.parquet"`, `f"select * from {table}"`) becomes a `TemplateAccess`; call
  arguments carry their string value or the caller parameter they are, so `"out/" + name` composes through any
  number of callers.
* **Effective summaries.** Per function, in terms of its own parameters only: returns, writes whose inputs are
  still parametric, template writes and pending accesses. Computed callees-first over `networkx` strongly
  connected components; recursive components use a worklist that re-queues callers of changed summaries, with
  a work budget and a cap on summary size (string templates could otherwise grow without bound).
* **Instantiation.** At a call site the callee's summary is bound to the arguments (positional offset for
  methods called on an instance, keywords by name). Concrete template text is materialised by the
  `TemplateMaterializer` - `DatasetResolver` for names, `SqlLineageMapper` for SQL - at the caller's location.
* **Output.** One `ExtractionResult` added with `LineageGraphBuilder.add_derived` (not counted as a file) and
  exposed as `ScanResult.linked`.

## Incremental scans

```mermaid
flowchart LR
  F[files] --> H[content digests]
  H --> SK{schema inputs<br/>digest}
  SK -- known --> SC[(cached catalog)]
  SK -- new --> PP[schema pre-pass] --> SC
  H --> K{per-file key<br/>content + context}
  K -- match --> V{trace verifies<br/>against catalog + modules?}
  V -- yes --> R[reuse result]
  V -- no --> X[extract, traced]
  K -- miss --> X
  X --> DB[(SQLite)]
  R & X --> L[link + build graph]
```

* **Keys.** A file's key is a digest of its content, path, language and the *context fingerprint*: cache
  format, a digest of the scanner's own source files (so unreleased code changes invalidate too), the
  interpreter and sqlglot / tree-sitter versions, plugin entry points and versions, every configuration field
  that influences extraction, and the content of rule files. Discovery settings, `min_confidence`,
  `infer_cooccurrence` and `workers` are not part of it: they act before or after extraction.
* **Verifying traces.** Extraction reads repository-wide facts (`RepositoryFacts`). The registry is built over
  proxies (`TracedCatalog`, `TracedModules`, `TracedTerraform`, `TracedDagster`, `TracedApplication`) that record each query - a
  relation name, a `(callee, importer)` pair, a Terraform symbol `(module, var.env)`, a file `file()` read, a
  directory `fileset()` listed, the storage of a Dagster asset `(key, path)`,
  the ORM model a name stands for `(name, importer)`, the routes of a module and the lines that register them - with a digest of the answer. A cached result is valid if the same queries give the same
  answers today, which gives early cutoff per relation, import and symbol: a new column in `raw.trades`
  re-extracts the readers of `raw.trades` only, a new module re-extracts the files whose imports it changes, a
  changed `terraform.tfvars` re-extracts the `.tf` files that use the variables it sets.
* **Durable facts.** The schema catalog is keyed by the digests of the scanned files a schema provider claims
  (a file a provider's `hint` does not match is not claimed),
  the explicit schema files, and size + mtime of the files providers read outside the scan (`SchemaProvider.inputs`:
  dbt artifacts, seeds). The four most recent catalogs are kept, so switching branches back and forth stays
  cheap. The `DagsterIndex` and the `ApplicationIndex` are durable facts too, keyed by the digests of all Python
  files (any of them may configure a code location, declare a model or mount a router).
* **Linking stays global.** Module summaries are symbolic, so a caller's cached result never embeds what a
  callee does; the linker re-resolves all summaries on every scan (milliseconds).
* **Store.** One SQLite file per repository (`files`: path, key, trace, payload; `facts`: name, key, payload,
  last use) with a layout version in `PRAGMA user_version`. Payloads are compressed tagged JSON written by a
  whitelisting codec. Unreadable databases are discarded; errors never fail a scan.

## Entitix import file

Deprecated (ADR-68): Entitix builds its rows from the OpenLineage events, with a port of this code. Until it is removed
both have to give the same document. `lineage-scan areas` keeps using the grouping.

`exporters/entitix.py` renders a graph as the JSON document Entitix imports (ADR-34..36): `entitix_document` lists
the rows of each data type in the order Entitix resolves them, with ids of the file linking entities, columns and
data models. `_Steps` groups what is done into processes - the requests to an API by its resource (ADR-51), a workflow's
tasks in dependency order, a module's functions (ADR-46) -, `_Model.mappings` turns flows and
the accesses no flow explains into step-column mappings, and `_one_target_per_use` fits them to Entitix's rule of
one mapping per step, column and usage - a column feeding several targets gets a step per target - before the
columns are derived from them. `tests/entitix_import.py` models Entitix's import rules so the tests can check that
nothing is skipped or rejected.

* **Areas.** `exporters/areas.py` divides the entities and processes into data models (ADR-52): `_material` collects what
  links them, `_Topics` adds what they are about by folder and name (ADR-53), `divided` finds the groups with
  `analysis/communities.py` (Louvain, deterministic), joins the smallest where there are too many and follows the
  `AreaPlan` people wrote (`areas.py`), which reaches the exporter in `ExportContext.areas`. The plan is applied when
  exporting, so it is no input of the cache.
* **What is data.** `_documented` narrows the graph to what Entitix documents (ADR-43): the evidence outside tests and
  samples (`discovery.files.is_test_path`, `is_sample_path`) of the datasets some evidence at `SURE` confidence names
  and the code uses or a schema declares, through `LineageGraph.restricted`.
* **Entities.** `_entity_names` names them (ADR-39): `_label` gives what a dataset is called in its system, datasets of
  one label and one system become one entity, and labels shared by several systems get `_system` as a qualifier.
  `_Apis` gives an endpoint its resource, which is its entity (ADR-45; what is done to an item stays with it, ADR-64), and
  `_Routes` matches the calls of a client to the routes the code base serves.
* **Columns.** `_Attributes` merges the fields declared for the datasets of an entity - for an API those of its endpoints,
  or else the parameters of its calls (ADR-49). `_columns` writes them first, in their order and with their details (data
  types cut to Entitix's 100 characters), then the other columns of its mappings, and `*` (type `ALL`) only where
  nothing else stands for the whole.
* **Activity.** `_activity` leaves what the processes do (ADR-51): of a handler the fields it stores, else those it returns,
  and the rows it deletes; no migrations, no clients of the served API, nothing lent (ADR-63): `_lending` follows
  `LineageGraph.uses` from the handlers to the modules they reach, and leaves out of other modules the functions others
  call (`LineageGraph.calls`), tests aside. `Job.entry_point` tells the modules that run by themselves.
* **Processes.** `_Steps._add_operations` names the processes of an API and its requests, `_process_titles` the others,
  with more of the path where two would share a name; `_processes` keeps those some mapping uses (ADR-40).
* **Uses.** `_access_usage` gives a use its operation (`READ`, `WRITE`, `UPDATE`, `DELETE`) from the HTTP method or the
  statement, on the columns the code names; a flow into a table as a whole targets its primary key (ADR-47).

## API and message payloads

`analysis/payloads.py` reads the fields of a payload (ADR-38). `JsonSchemas` wraps one document and follows its
local `$ref` pointers (cycles end at a fixed depth); `fields` takes the top-level properties - of the items, for an
array - with `allOf` parts merged and `oneOf` / `anyOf` alternatives united, and `type_of` writes a property's type
as Entitix's OpenAPI harvest does. `avro_fields` does the same for Avro records (logical types, unions with
`null`), and `message_fields` picks one or the other for an AsyncAPI message (`schemaFormat`, AsyncAPI 3
multi-format schemas, `oneOf` messages). `ApiSpecExtractor` attaches the fields of each path (what `GET` returns,
then what the other operations are sent and return) and each channel (the payloads of its messages) to its
dataset as a `DatasetSchema` of the `ExtractionResult`; the graph builder merges the schemas of a dataset found in
several documents.

## Concurrency

`Scanner` uses a `ProcessPoolExecutor` once a repository has more than a couple of dozen files. Each worker
builds its registry once (pool initializer), receiving the `RepositoryFacts` from the pre-pass (the
`SchemaCatalog`, the `ModuleIndex`, the `TerraformIndex` - module sources only, evaluated lazily in each
worker - and the `DagsterIndex`, resolved storage only); module summaries travel back with each result and are linked in the parent process. With the cache
enabled, only files that need extraction are sent to the pool, each worker owns a `Recorder`, and traces come
back with the results. Results are plain
picklable value objects; `Attributes` is a custom immutable mapping precisely because `MappingProxyType` cannot
be pickled.

## Error handling

A single bad file never aborts a scan: `extract_file` converts exceptions into `Diagnostic` objects;
frontends raise `FrontendError` so the factory can fall back (python-ast -> lexical, tree-sitter -> lexical);
SQL parse failures fall back to regex extraction and are reported as info diagnostics.

## Security

* Credentials are never part of a dataset identity (userinfo, query strings and fragments are dropped) and every
  evidence snippet passes through `domain.redaction.redact`.
* The HTML report escapes `</script>` sequences in embedded JSON and renders all user data through
  `textContent`.
* XML is parsed with the stdlib parser, which does not resolve external entities.
* The only network access is the opt-in `emit` command.
