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
  docker-compose) with expected cross-language lineage, a secret-leak check across every output format and
  sequential/parallel equivalence.
* Stress tests on real projects (sqlglot, networkx, mypy - up to ~900 files in ~2s) used to tune precision:
  language scoping, shape-dependent filters without dynamic targets, library-prefixed dataframe readers and
  bounded co-occurrence inference.

## 4. Roadmap

* ~~Schema-aware column lineage (`SELECT *` expansion) from dbt `catalog.json`, information_schema dumps or DDL.~~
  (0.2, see section 5)
* ~~`INDIRECT` column lineage (filters, joins, group-bys) in the OpenLineage facet.~~ (0.2, see section 5)
* ~~Cross-module call graphs for Python~~ (0.2, see section 6); JVM languages remain.
* CloudFormation / Kubernetes CRDs / Airflow DAG task dependencies.
* ~~Incremental scans with a content-hash cache.~~ (0.2, see section 7)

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
