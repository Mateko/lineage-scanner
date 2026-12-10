# Changelog

## 0.1.0 - 2026-12-10

Initial release.

- Polyglot static scanner: Python (AST), SQL/dbt (sqlglot), notebooks, JVM, JS/TS, Go, .NET, Rust, Ruby, PHP,
  R, Julia, MATLAB, shell, configuration files, OpenAPI/AsyncAPI, Terraform.
- Three frontends (python-ast, tree-sitter, universal lexer) over a shared intermediate representation.
- ~300 declarative rules including market-data vendors and execution APIs; YAML rule files and entry-point plugins.
- Table and column-level SQL lineage, taint-based data-flow with inter-procedural summaries.
- Exporters: JSON, OpenLineage, HTML, Mermaid, DOT, CSV, Markdown; OpenLineage HTTP emitter.
- CLI: `scan`, `inventory`, `impact`, `emit`, `rules`, `languages`, `formats`.
