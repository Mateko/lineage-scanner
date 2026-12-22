"""Command line interface: ``lineage-scan``."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Annotated, Any

import typer
from rich.console import Console
from rich.progress import BarColumn, MofNCompleteColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn
from rich.table import Table

from lineage_scanner import HOMEPAGE, __version__
from lineage_scanner.analysis.code.frontends.treesitter import treesitter_available
from lineage_scanner.areas import AREAS_FILENAME, AreaPlan
from lineage_scanner.config import ConfigError, ScanConfig
from lineage_scanner.discovery.languages import CONFIG_LANGUAGES, PROGRAMMING_LANGUAGES, Language
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.exporters import (
    ExportContext,
    Exporter,
    OpenLineageExporter,
    available_exporters,
    emit_events,
    inventory,
)
from lineage_scanner.exporters.entitix import entitix_document, proposed_areas
from lineage_scanner.exporters.openlineage import OpenLineageTransportError
from lineage_scanner.extractors.registry import collect_rules
from lineage_scanner.pipeline.scanner import Scanner, ScanResult
from lineage_scanner.serialization import graph_from_dict

app = typer.Typer(
    name="lineage-scan",
    help="Discover every data source in a codebase and build its data lineage.",
    no_args_is_help=True,
    add_completion=False,
)
console = Console(stderr=True)
stdout = Console()

DEFAULT_FORMATS = ["json", "html", "openlineage"]


def _version(value: bool) -> None:
    if value:
        stdout.print(f"lineage-scanner {__version__} - {HOMEPAGE}")
        raise typer.Exit


@app.callback()
def main(
    version: Annotated[
        bool, typer.Option("--version", callback=_version, is_eager=True, help="Show version and exit.")
    ] = False,
) -> None:
    """lineage-scanner command line."""


@app.command()
def scan(
    path: Annotated[Path, typer.Argument(exists=True, help="Repository or file to scan.")] = Path(),
    formats: Annotated[
        list[str] | None, typer.Option("--format", "-f", help="Output format (repeatable). See `formats`.")
    ] = None,
    output: Annotated[Path, typer.Option("--output", "-o", help="Output directory.")] = Path("lineage-report"),
    config_file: Annotated[Path | None, typer.Option("--config", "-c", exists=True, help="Config file.")] = None,
    dialect: Annotated[str | None, typer.Option(help="SQL dialect tried first (snowflake, bigquery, tsql...).")] = None,
    sql_namespace: Annotated[str | None, typer.Option(help="Namespace for tables of unknown systems.")] = None,
    backend: Annotated[str | None, typer.Option(help="Parser backend: auto | lexical | treesitter.")] = None,
    min_confidence: Annotated[float | None, typer.Option(min=0.0, max=1.0, help="Drop weaker evidence.")] = None,
    workers: Annotated[int | None, typer.Option(min=1, help="Worker processes (default: CPU count).")] = None,
    include: Annotated[list[str] | None, typer.Option(help="Only scan matching globs (repeatable).")] = None,
    exclude: Annotated[list[str] | None, typer.Option(help="Skip matching globs (repeatable).")] = None,
    rules: Annotated[list[Path] | None, typer.Option("--rules", exists=True, help="Extra YAML rule file.")] = None,
    schemas: Annotated[
        list[Path] | None,
        typer.Option(
            "--schema",
            exists=True,
            dir_okay=False,
            help="Table schemas (repeatable): dbt catalog/manifest, JSON/YAML mapping, information_schema CSV, DDL, "
            "ddl.ndjson of ddl-harvester.",
        ),
    ] = None,
    no_schema_inference: Annotated[
        bool, typer.Option("--no-schema-inference", help="Do not learn schemas from DDL / dbt files in PATH.")
    ] = False,
    no_cross_module: Annotated[
        bool, typer.Option("--no-cross-module", help="Do not follow Python data-flow across project modules.")
    ] = False,
    cache: Annotated[
        bool | None, typer.Option("--cache/--no-cache", help="Reuse results of unchanged files between scans.")
    ] = None,
    cache_dir: Annotated[
        Path | None,
        typer.Option("--cache-dir", file_okay=False, help="Cache directory (implies --cache; default: user cache)."),
    ] = None,
    project: Annotated[str | None, typer.Option(help="Job namespace (default: folder name).")] = None,
    no_gitignore: Annotated[bool, typer.Option("--no-gitignore", help="Ignore .gitignore files.")] = False,
    no_dynamic: Annotated[bool, typer.Option("--no-dynamic", help="Hide runtime-only sources.")] = False,
    no_literals: Annotated[bool, typer.Option("--no-literals", help="Skip free string literals.")] = False,
    no_inference: Annotated[bool, typer.Option("--no-inference", help="No co-occurrence flows.")] = False,
    quiet: Annotated[bool, typer.Option("--quiet", "-q", help="Only print output paths.")] = False,
) -> None:
    """Scan PATH and write lineage reports."""
    overrides: dict[str, Any] = {
        "sql_dialect": dialect,
        "sql_namespace": sql_namespace,
        "parser_backend": backend,
        "min_confidence": min_confidence,
        "workers": workers,
        "include": tuple(include) if include else None,
        "exclude": tuple(exclude) if exclude else None,
        "rule_files": tuple(rules) if rules else None,
        "schema_files": tuple(schemas) if schemas else None,
        "infer_schemas": False if no_schema_inference else None,
        "cross_module": False if no_cross_module else None,
        "cache": True if cache_dir is not None and cache is None else cache,
        "cache_dir": cache_dir,
        "project": project,
        "respect_gitignore": False if no_gitignore else None,
        "include_dynamic": False if no_dynamic else None,
        "include_literals": False if no_literals else None,
        "infer_cooccurrence": False if no_inference else None,
    }
    try:
        config = ScanConfig.load(path, config_file, overrides)
        areas = _areas(config, path)
    except ConfigError as error:
        console.print(f"[red]{error}[/red]")
        raise typer.Exit(2) from error
    config = _without_reports(config, path, output)
    exporters = available_exporters()
    selected = formats or DEFAULT_FORMATS
    unknown = [f for f in selected if f not in exporters]
    if unknown:
        console.print(f"[red]Unknown format(s): {', '.join(unknown)}. Available: {', '.join(exporters)}[/red]")
        raise typer.Exit(2)
    result = _run_scan(Scanner(config), path, quiet=quiet)
    output.mkdir(parents=True, exist_ok=True)
    context = ExportContext(root=str(result.root), project=config.project_name(result.root), areas=areas)
    written: list[tuple[Path, Exporter]] = []
    for name in selected:
        exporter = exporters[name]()
        target = output / f"lineage.{exporter.extension}"
        target.write_text(exporter.render(result.graph, context), encoding="utf-8")
        written.append((target, exporter))
    if "entitix" in selected:
        console.print("[yellow]The format entitix is deprecated and goes in the next minor version: import "
                      "lineage.ndjson (format openlineage) into Entitix instead.[/yellow]")  # fmt: skip
    if not quiet:
        _print_summary(result)
        _suggest_entitix(written)
    for target, _ in written:
        stdout.print(str(target))


def _without_reports(config: ScanConfig, root: Path, output: Path) -> ScanConfig:
    """``config`` excluding ``output`` when it is inside ``root``: a scan does not read the reports of the last one."""
    try:
        inside = output.resolve().relative_to(root.resolve())
    except ValueError:
        return config
    if not root.is_dir() or not inside.parts:
        return config
    return config.model_copy(update={"exclude": (*config.exclude, f"/{inside.as_posix()}/")})


def _areas(config: ScanConfig, root: Path) -> AreaPlan:
    """The areas people decided on: of the configured file, or the one at the root of the scan."""
    path = config.areas_file or _areas_path(root)
    return AreaPlan.read(path) if config.areas_file is not None or path.is_file() else AreaPlan()


def _areas_path(root: Path) -> Path:
    return (root if root.is_dir() else root.parent) / AREAS_FILENAME


@app.command("areas")
def areas_command(
    path: Annotated[Path, typer.Argument(exists=True, file_okay=False, help="Repository to scan.")] = Path(),
    config_file: Annotated[Path | None, typer.Option("--config", "-c", exists=True, help="Config file.")] = None,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Only print the areas.")] = False,
) -> None:
    """Propose the areas of PATH and write them to a file to correct: the data models of the Entitix import file.

    The file is followed by every scan. Run again, the command adds the entities it does not name yet.
    """
    try:
        config = ScanConfig.load(path, config_file)
        target = config.areas_file or _areas_path(path)
        plan = AreaPlan.read(target) if target.is_file() else AreaPlan()
    except ConfigError as error:
        console.print(f"[red]{error}[/red]")
        raise typer.Exit(2) from error
    result = _run_scan(Scanner(config), path, quiet=False)
    context = ExportContext(root=str(result.root), project=config.project_name(result.root), areas=plan)
    document = entitix_document(result.graph, context)
    extended = plan.extended(proposed_areas(document))
    table = Table(title=f"Areas ({len(extended.areas)})")
    table.add_column("Area", overflow="fold")
    table.add_column("Entities", overflow="fold")
    for area, members in extended.areas.items():
        table.add_row(area, ", ".join(members))
    stdout.print(table)
    if dry_run:
        return
    if extended == plan:
        console.print(f"[dim]{target} names every entity already[/dim]")
        return
    target.write_text(extended.render(), encoding="utf-8")
    stdout.print(str(target))


@app.command("inventory")
def inventory_command(
    path: Annotated[Path, typer.Argument(exists=True, help="Repository or file to scan.")] = Path(),
    kind: Annotated[str | None, typer.Option(help="Only show one dataset kind.")] = None,
    backend: Annotated[str | None, typer.Option(help="Parser backend: auto | lexical | treesitter.")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON instead of a table.")] = False,
) -> None:
    """Print the data-source inventory of PATH (no files written)."""
    config = ScanConfig.load(path, overrides={"parser_backend": backend})
    result = _run_scan(Scanner(config), path, quiet=as_json)
    rows = [r for r in inventory(result.graph) if kind is None or r.dataset.kind.value == kind]
    if as_json:
        stdout.print_json(json.dumps([
            {"id": r.dataset.id, "kind": r.dataset.kind.value, "modes": list(r.modes), "where": r.first_location,
             "confidence": r.max_confidence} for r in rows
        ]))  # fmt: skip
        return
    table = Table(title=f"Data sources ({len(rows)})", show_lines=False)
    for column in ("Dataset", "Kind", "Modes", "First seen", "Up", "Down", "Conf."):
        table.add_column(column, overflow="fold", justify="right" if column in {"Up", "Down", "Conf."} else "left")
    for row in rows:
        table.add_row(
            row.dataset.id,
            row.dataset.kind.value,
            ", ".join(row.modes),
            row.first_location,
            str(row.upstream),
            str(row.downstream),
            f"{row.max_confidence:.2f}",
        )
    stdout.print(table)


@app.command()
def impact(
    graph_file: Annotated[Path, typer.Argument(exists=True, help="lineage.json produced by `scan`.")],
    dataset: Annotated[str, typer.Argument(help="Dataset id (or a unique substring of it).")],
    upstream: Annotated[bool, typer.Option("--upstream", help="Show sources instead of consumers.")] = False,
    depth: Annotated[int | None, typer.Option(min=1, help="Maximum hops.")] = None,
) -> None:
    """Impact analysis: everything downstream (or upstream) of DATASET."""
    graph = _load_graph(graph_file)
    dataset_id = _match_dataset(graph, dataset)
    related = graph.upstream(dataset_id, depth) if upstream else graph.downstream(dataset_id, depth)
    title = f"{'Upstream of' if upstream else 'Downstream of'} {dataset_id} ({len(related)})"
    table = Table(title=title)
    table.add_column("Dataset", overflow="fold")
    table.add_column("Kind")
    for item in related:
        table.add_row(item.id, item.kind.value)
    stdout.print(table)


@app.command()
def emit(
    report: Annotated[Path, typer.Argument(exists=True, help="lineage.ndjson (or lineage.json) of `scan`.")],
    url: Annotated[str, typer.Option(help="OpenLineage endpoint, e.g. http://localhost:5000 (Marquez).")],
    api_key: Annotated[str | None, typer.Option(envvar="OPENLINEAGE_API_KEY", help="Bearer token.")] = None,
    batch: Annotated[
        bool, typer.Option("--batch", help="Send all events in one request, to /api/v1/lineage/batch (Entitix).")
    ] = False,
) -> None:
    """Send OpenLineage events to a lineage backend (Marquez, DataHub, OpenMetadata, Entitix ...)."""
    events = _events(report)
    try:
        sent = emit_events(events, url, api_key=api_key, batch=batch)
    except OpenLineageTransportError as error:
        console.print(f"[red]{error}[/red]")
        raise typer.Exit(1) from error
    stdout.print(f"Sent {sent} OpenLineage events to {url}")


@app.command("rules")
def rules_command(
    language: Annotated[str | None, typer.Option(help="Only rules applying to this language.")] = None,
    search: Annotated[str | None, typer.Option(help="Substring of rule id / pattern.")] = None,
) -> None:
    """List detection rules (built-in, plugins and configured rule files)."""
    call_rules, assignment_rules = collect_rules(ScanConfig())
    table = Table(title="Detection rules")
    for column in ("Id", "Kind", "Mode", "Target", "Patterns"):
        table.add_column(column, overflow="fold")
    count = 0
    for rule in call_rules:
        if language and rule.languages and language not in rule.languages:
            continue
        haystack = " ".join((rule.id, *rule.patterns)).lower()
        if search and search.lower() not in haystack:
            continue
        count += 1
        patterns = ", ".join(rule.patterns[:4]) + (" ..." if len(rule.patterns) > 4 else "")
        table.add_row(rule.id, rule.kind.value, rule.mode.value, rule.target, patterns)
    stdout.print(table)
    stdout.print(f"{count} call rules shown, {len(assignment_rules)} declaration rules loaded.")


@app.command()
def languages() -> None:
    """Show supported languages and which parser backend handles them."""
    table = Table(title="Supported languages")
    table.add_column("Language")
    table.add_column("Analysis")
    for language in Language:
        if language is Language.PYTHON:
            analysis = "Python AST + constant propagation + inter-procedural taint"
        elif language in PROGRAMMING_LANGUAGES:
            analysis = "tree-sitter" if treesitter_available(language) else "universal lexer"
            analysis += " + rules + taint"
        elif language in CONFIG_LANGUAGES:
            analysis = "config values, docker-compose, dbt YAML, OpenAPI/AsyncAPI"
        elif language is Language.SQL:
            analysis = "sqlglot table + column lineage, dbt/Jinja"
        elif language is Language.NOTEBOOK:
            analysis = "code cells + %%sql magics"
        elif language is Language.HCL:
            analysis = "Terraform data resources"
        else:
            analysis = "CLI commands (aws/gsutil/psql/bq/curl ...)"
        table.add_row(language.value, analysis)
    stdout.print(table)


@app.command()
def formats() -> None:
    """List output formats."""
    table = Table(title="Output formats")
    table.add_column("Name")
    table.add_column("File")
    table.add_column("Description")
    for name, exporter in available_exporters().items():
        entitix = "; imports into Entitix" if exporter.imports_into_entitix else ""
        table.add_row(name, f"lineage.{exporter.extension}", exporter.description + entitix)
    stdout.print(table)


# ---------------------------------------------------------------- helpers
def _suggest_entitix(written: list[tuple[Path, Exporter]]) -> None:
    """Reports just written that Entitix imports (on stderr: stdout lists the files)."""
    names = [target.name for target, exporter in written if exporter.imports_into_entitix]
    if names:
        console.print(f"[dim]Import {' and '.join(names)} into Entitix (Import, format OpenLineage) for column-level "
                      f"lineage, impact analysis and data governance: {HOMEPAGE}[/dim]")  # fmt: skip


def _run_scan(scanner: Scanner, path: Path, *, quiet: bool) -> ScanResult:
    if quiet or not console.is_terminal or os.environ.get("CI"):
        return scanner.scan(path)
    files = scanner.discover(path)
    with Progress(
        SpinnerColumn(), TextColumn("[bold]Scanning"), BarColumn(), MofNCompleteColumn(), TimeElapsedColumn(),
        TextColumn("{task.fields[current]}", style="dim"), console=console, transient=True,
    ) as progress:  # fmt: skip
        task = progress.add_task("scan", total=len(files), current="")
        return scanner.scan(path, progress=lambda f: progress.update(task, advance=1, current=f.relative_path[-60:]))


def _print_summary(result: ScanResult) -> None:
    stats = result.graph.stats()
    table = Table(title=f"lineage-scanner - {result.root.name} ({result.duration_seconds:.1f}s)", show_header=False)
    table.add_column(style="bold")
    table.add_column(justify="right")
    for label, value in (
        ("Files scanned", stats.files), ("Data sources (datasets)", stats.datasets), ("Accesses", stats.accesses),
        ("Lineage flows", stats.flows), ("Column mappings", stats.column_mappings),
        ("Known table schemas", len(result.catalog)), ("Diagnostics", stats.diagnostics),
    ):  # fmt: skip
        table.add_row(label, str(value))
    for kind, count in stats.datasets_by_kind.items():
        table.add_row(f"  {kind}", str(count))
    if result.cache is not None:
        schemas = ", schemas reused" if result.cache.schemas_reused else ""
        table.add_row("Cache", f"{result.cache.reused} reused / {result.cache.extracted} extracted{schemas}")
    console.print(table)


def _events(report: Path) -> list[dict[str, Any]]:
    """The events of a scan: as ``lineage.ndjson`` has them, or made from ``lineage.json``, which knows less (not
    which modules call each other, nor the areas)."""
    if report.suffix.lower() == ".ndjson":
        try:
            return [json.loads(line) for line in report.read_text(encoding="utf-8").splitlines() if line.strip()]
        except json.JSONDecodeError as error:
            console.print(f"[red]{report} holds no OpenLineage events: {error}[/red]")
            raise typer.Exit(2) from error
    graph = _load_graph(report)
    metadata = json.loads(report.read_text(encoding="utf-8")).get("metadata", {})
    context = ExportContext(root=metadata.get("root", ""), project=metadata.get("project", ""))
    return OpenLineageExporter().events(graph, context)


def _load_graph(path: Path) -> LineageGraph:
    try:
        return graph_from_dict(json.loads(path.read_text(encoding="utf-8")))
    except (json.JSONDecodeError, KeyError, ValueError) as error:
        console.print(f"[red]{path} is not a lineage-scanner JSON report: {error}[/red]")
        raise typer.Exit(2) from error


def _match_dataset(graph: LineageGraph, query: str) -> str:
    if query in graph.datasets:
        return query
    matches = [d for d in graph.datasets if query.lower() in d.lower()]
    if len(matches) == 1:
        return matches[0]
    console.print(f"[red]{'No' if not matches else 'Ambiguous'} dataset matching {query!r}[/red]")
    for match in matches[:20]:
        console.print(f"  {match}")
    raise typer.Exit(1)


if __name__ == "__main__":  # pragma: no cover
    app()
