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
    MI[ModuleIndex<br/>pre-pass]
    REG[extractors.registry<br/>composition root]
    LNK[CrossModuleLinker<br/>post-pass]
  end
  subgraph Ports["Ports"]
    EXT[[Extractor]]
    FE[[Frontend]]
    SP[[SchemaProvider]]
    EXP[[Exporter]]
  end
  subgraph Domain["Domain (pure)"]
    M[models: Dataset, Job, Access, Flow, ColumnMapping]
    N[naming: DatasetResolver]
    RD[redaction]
    G[LineageGraph / Builder]
  end
  subgraph Adapters_out["Driven adapters"]
    X1[Code / SQL / Notebook / Config / ApiSpec / Terraform / Shell extractors]
    X2[python-ast / tree-sitter / lexical frontends]
    X3[JSON / OpenLineage / HTML / Mermaid / DOT / CSV / Markdown]
    X4[SQL DDL / dbt properties / dbt project artifacts + seeds]
  end
  CLI --> SC
  API --> SC
  SC --> COL --> SP
  SC --> MI
  SC --> LNK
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
| Application | `pipeline/` | schemas, extractors, discovery, domain | Orchestrate discovery -> schema pre-pass + module index -> parallel extraction -> cross-module linking -> graph |
| Presentation | `exporters/`, `cli/` | domain | Render graphs, user interface |

## Design patterns and principles

| Pattern | Where | Why |
|---|---|---|
| Hexagonal architecture | whole project | Parsers and formats change; the domain does not |
| Value objects (frozen, slotted dataclasses) | `domain/models.py` | Hashable, de-duplicable, safe to share across processes |
| Strategy | `Frontend`, `Exporter`, `SchemaProvider`, `ModeStrategy`, `ValueFilter` | Interchangeable algorithms chosen at runtime |
| Adapter | tree-sitter / lexical / `ast` frontends -> `CodeModel` | One downstream analysis for every language |
| Chain of responsibility | `ExtractorRegistry.select` | The most specific extractor (OpenAPI before generic YAML) wins |
| Interpreter / data-driven rules | `CallRule` + `RuleEngine` | New libraries are data, not code (Open/Closed) |
| Facade | `Scanner`, `lineage_scanner.scan()` | One call hides discovery, pooling and graph building |
| Builder | `LineageGraphBuilder`, `SchemaCatalogBuilder` | Incremental merge, de-duplication, inference before freezing into an immutable aggregate |
| Composition root / DI | `extractors.registry.build_context` | Services created once and injected - easy to test or replace |
| Plugin (entry points) | rules, extractors, exporters, schema providers | Extension without forking |
| Compositional analysis (map / reduce) | `DataflowAnalyzer` -> `ModuleLinkage` -> `CrossModuleLinker` | Files stay independent (parallel, cacheable); facts spanning files are resolved once, in the parent process |

SOLID in practice: every extractor/exporter has a single reason to change; adding rules or formats never
edits the engine; extractors depend on the `ExtractionContext` abstraction; ports are narrow (`supports` /
`extract`, `parse`, `render`).

## Domain model

```mermaid
classDiagram
  class Dataset { namespace; name; kind; id() }
  class Job { namespace; name; language }
  class Access { dataset; mode; job; location; detector; confidence; evidence; attributes }
  class Flow { source; target; job; location; detector; confidence; columns }
  class ColumnMapping { target_column; source_column; transformation; is_dataset_level }
  Access --> Dataset
  Access --> Job
  Flow --> Dataset : source
  Flow --> Dataset : target
  Flow --> ColumnMapping
```

* `Dataset` identity is `(namespace, name)` only - the same S3 object seen by Terraform and by Python collapses
  into one node regardless of the `kind` each detector assigned.
* `Access.mode` is `read`, `write`, `read_write` or `reference` (declared but not exercised: configs, IaC,
  connection objects).
* A `Job` is a source file; functions/cells are recorded in `Access.attributes["scope"|"cell"]`.
* `domain/linkage.py` holds the symbolic, picklable per-module summaries (`ModuleLinkage`, `FunctionSummary`,
  `TemplateAccess`, `LinkCall` and the symbols `ParamRef`, `CallRef`, `AccessRef`) that workers return next to
  their results.
* `ColumnMapping.transformation` is an OpenLineage subtype; `TransformationType.lineage_type` gives `DIRECT` or
  `INDIRECT`. A mapping whose `target_column` is `DATASET_LEVEL` (empty) affects the whole target (filters,
  joins, grouping, sorting) and maps onto the facet's `dataset` list.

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
7. **LineageGraphBuilder** merges results, unions column mappings of duplicate flows and (optionally) infers
   low-confidence co-occurrence flows for writes that nothing explained, skipping large modules.

## Schema pre-pass and column lineage

```mermaid
flowchart LR
  F[discovered files] --> P{SchemaProvider<br/>first that supports}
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
   seed CSV headers next to a `dbt_project.yml` - `target/` itself is not scanned) and explicit schema files.
   Each relation carries a `SchemaOrigin`; the most trustworthy one wins (catalog > declared > inferred >
   documented), independent of file order.
2. **Resolve.** Definitions are processed in dependency order (`graphlib`), each one's output columns computed
   with the catalog built so far, so `SELECT *` expands through chains of views and models. A few extra passes
   cover dependencies that only match after name normalisation.
3. **Look up.** Names match exactly, then by a *unique* suffix. For each query, `sqlglot_mapping` builds a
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

## Concurrency

`Scanner` uses a `ProcessPoolExecutor` once a repository has more than a couple of dozen files. Each worker
builds its registry once (pool initializer), receiving the `SchemaCatalog` and the `ModuleIndex` from the
pre-pass; module summaries travel back with each result and are linked in the parent process. Results are plain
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
