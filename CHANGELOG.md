# Changelog

## Unreleased

### Added
- Schema-aware column lineage: a schema pre-pass learns table schemas from DDL, views/CTAS and dbt models
  (resolved in dependency order), dbt properties YAML, `target/catalog.json` / `manifest.json` and seeds next
  to `dbt_project.yml`, and explicit files (`--schema`, `schema_files`: dbt artifacts, JSON/YAML mappings,
  `information_schema` CSV, DDL). `SELECT *` expands through chains of views and models.
- INDIRECT column lineage following OpenLineage: `FILTER`, `JOIN`, `GROUP_BY`, `SORT` (dataset-level) and
  `WINDOW`, `CONDITIONAL` (per column). Exported in the facet's `dataset` list and `transformations[].type`.
- Column lineage for `MERGE`, `UPDATE` and `SELECT ... INTO`.
- `lineage_scanner.schema_providers` entry point; `--no-schema-inference`; "Known table schemas" in the summary.

### Changed
- JSON report schema 1.1: column mappings carry `type` (`DIRECT`/`INDIRECT`); dataset-level mappings have
  `"target": null`.
- `LAG`/`LEAD`/`FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE` are `TRANSFORMATION`, not `AGGREGATION`.

### Fixed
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
