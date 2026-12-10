# Research and design decisions

Research carried out before implementation (December 2026), the options considered and the decisions taken.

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

* Schema-aware column lineage (`SELECT *` expansion) from dbt `catalog.json`, information_schema dumps or DDL.
* `INDIRECT` column lineage (filters, joins, group-bys) in the OpenLineage facet.
* Cross-module call graphs for Python and JVM.
* CloudFormation / Kubernetes CRDs / Airflow DAG task dependencies.
* Incremental scans with a content-hash cache.
