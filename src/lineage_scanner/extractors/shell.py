"""Shell scripts (and ``run:`` steps in CI YAML): data CLIs such as aws/gsutil/psql/bq/curl."""

from __future__ import annotations

import re
import shlex
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Final

from lineage_scanner.analysis.code.literals import LiteralClassifier, LiteralKind
from lineage_scanner.analysis.sql.mapper import SqlContext, SqlFindings, SqlLineageMapper
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.models import (
    Access,
    AccessMode,
    Confidence,
    Dataset,
    DatasetKind,
    ExtractionResult,
    Flow,
    Job,
    SourceLocation,
    freeze_attributes,
)
from lineage_scanner.domain.naming import DatasetResolver
from lineage_scanner.domain.redaction import evidence
from lineage_scanner.extractors.base import Extractor

_SQL_FLAGS: Final[dict[str, tuple[str, ...]]] = {
    "psql": ("-c", "--command"), "mysql": ("-e", "--execute"), "sqlcmd": ("-Q", "-q", "--query"),
    "snowsql": ("-q", "--query"), "beeline": ("-e",), "hive": ("-e",), "spark-sql": ("-e",),
    "impala-shell": ("-q", "--query"), "trino": ("--execute",), "presto": ("--execute",),
    "clickhouse-client": ("-q", "--query"), "duckdb": ("-c",), "bq": ("query",), "sqlite3": (),
    "cqlsh": ("-e", "--execute"), "vsql": ("-c",), "bteq": (), "isql": (), "athena": ("--query-string",),
}  # fmt: skip
_COPY_TOOLS: Final = frozenset({"cp", "mv", "sync", "rsync", "copy"})
_CONTINUATION: Final = re.compile(r"\\\n")
_HTTP_WRITE_FLAGS: Final = frozenset(
    {"-d", "--data", "--data-raw", "--data-binary", "-F", "--form", "-T", "--upload-file", "--json"}
)


@dataclass(slots=True)
class ShellFindings:
    accesses: list[Access] = field(default_factory=list)
    flows: list[Flow] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _Command:
    tokens: tuple[str, ...]
    line: int
    text: str


class ShellCommandAnalyzer:
    """Understands the data-moving subset of common CLIs."""

    def __init__(self, resolver: DatasetResolver, sql: SqlLineageMapper, classifier: LiteralClassifier) -> None:
        self._resolver = resolver
        self._sql = sql
        self._classifier = classifier

    def analyze(self, script: str, job: Job, path: str, first_line: int = 1) -> ShellFindings:
        findings = ShellFindings()
        for command in _commands(script, first_line):
            self._command(command, job, path, findings)
        return findings

    def _command(self, command: _Command, job: Job, path: str, findings: ShellFindings) -> None:
        tokens = command.tokens
        program = tokens[0].rsplit("/", 1)[-1]
        emit = _Emitter(job, path, command, findings)
        handled: set[str] = set()
        if program in {"aws", "gsutil", "gcloud", "azcopy", "rclone", "hdfs", "hadoop", "s5cmd"}:
            handled |= self._copy(tokens, emit)
        elif program in {"curl", "wget", "http", "https", "xh"}:
            handled |= self._http(program, tokens, emit)
        if program in _SQL_FLAGS:
            handled |= self._sql_cli(program, tokens, command, job, path, findings)
        if program in {"bq"} and len(tokens) > 3 and tokens[1] in {"load", "extract"}:
            handled |= self._bq_transfer(tokens, emit)
        if program.startswith("kafka-console-"):
            topic = _flag_value(tokens, ("--topic",))
            if topic:
                mode = AccessMode.WRITE if "producer" in program else AccessMode.READ
                emit(Dataset("kafka", topic, DatasetKind.STREAM), mode, "shell.kafka")
                handled.add(topic)
        for token in tokens[1:]:
            if token in handled or (token.startswith("-") and "=" not in token):
                continue
            value = token.split("=", 1)[1] if token.startswith("-") else token
            finding = self._classifier.classify(value)
            if finding is not None and finding.kind is not LiteralKind.SQL and finding.dataset is not None:
                emit(finding.dataset, AccessMode.REFERENCE, "shell.literal", Confidence.MEDIUM)

    def _copy(self, tokens: Sequence[str], emit: _Emitter) -> set[str]:
        positional = [t for t in tokens[1:] if not t.startswith("-")]
        verbs = [p for p in positional if p in _COPY_TOOLS or p in {"put", "get", "-put", "-get", "copyFromLocal"}]
        if not verbs:
            return set()
        after = positional[positional.index(verbs[0]) + 1 :]
        if len(after) < 2:
            return set()
        source, target = after[-2], after[-1]
        datasets = [self._resolver.resolve(source, DatasetKind.FILE), self._resolver.resolve(target, DatasetKind.FILE)]
        if datasets[0] is None or datasets[1] is None:
            return set()
        emit(datasets[0], AccessMode.READ, "shell.copy")
        emit(datasets[1], AccessMode.WRITE, "shell.copy")
        emit.flow(datasets[0], datasets[1], "shell.copy")
        return {source, target}

    def _http(self, program: str, tokens: Sequence[str], emit: _Emitter) -> set[str]:
        urls = [t for t in tokens[1:] if t.startswith(("http://", "https://"))]
        if not urls:
            return set()
        method = (_flag_value(tokens, ("-X", "--request")) or "").upper()
        writes = method in {"POST", "PUT", "PATCH", "DELETE"} or any(t in _HTTP_WRITE_FLAGS for t in tokens)
        handled = set(urls)
        output = _flag_value(tokens, ("-o", "--output", "-O", "--output-document"))
        for url in urls:
            dataset = self._resolver.resolve(url, DatasetKind.API)
            if dataset is None:
                continue
            emit(dataset, AccessMode.WRITE if writes else AccessMode.READ, f"shell.{program}")
            if output and not writes:
                target = self._resolver.file(output)
                if target is not None:
                    emit(target, AccessMode.WRITE, f"shell.{program}")
                    emit.flow(dataset, target, f"shell.{program}")
                    handled.add(output)
        return handled

    def _sql_cli(
        self, program: str, tokens: Sequence[str], command: _Command, job: Job, path: str, findings: ShellFindings
    ) -> set[str]:
        flags = _SQL_FLAGS[program]
        candidates = [_flag_value(tokens, flags)] if flags else []
        candidates += [t for t in tokens[1:] if " " in t]
        handled: set[str] = set()
        for sql in filter(None, candidates):
            context = SqlContext(
                job,
                path,
                command.line,
                f"shell.{program}",
                Confidence.HIGH,
                attributes={"cli": program},
                relative_lines=False,
            )
            mapped: SqlFindings = self._sql.map_sql(sql, context)
            if mapped.accesses:
                findings.accesses.extend(mapped.accesses)
                findings.flows.extend(mapped.flows)
                handled.add(sql)
        return handled

    def _bq_transfer(self, tokens: Sequence[str], emit: _Emitter) -> set[str]:
        positional = [t for t in tokens[2:] if not t.startswith("-")]
        if len(positional) < 2:
            return set()
        table = self._resolver.table(positional[0].replace(":", "."), "bigquery")
        location = self._resolver.resolve(positional[1], DatasetKind.FILE)
        if table is None or location is None:
            return set()
        if tokens[1] == "load":
            emit(location, AccessMode.READ, "shell.bq")
            emit(table, AccessMode.WRITE, "shell.bq")
            emit.flow(location, table, "shell.bq")
        else:
            emit(table, AccessMode.READ, "shell.bq")
            emit(location, AccessMode.WRITE, "shell.bq")
            emit.flow(table, location, "shell.bq")
        return {positional[0], positional[1]}


@dataclass(frozen=True, slots=True)
class _Emitter:
    """Appends accesses / flows for one shell command."""

    job: Job
    path: str
    command: _Command
    findings: ShellFindings

    @property
    def _location(self) -> SourceLocation:
        return SourceLocation(self.path, self.command.line)

    def __call__(self, dataset: Dataset, mode: AccessMode, detector: str, confidence: float = Confidence.HIGH) -> None:
        self.findings.accesses.append(
            Access(
                dataset=dataset,
                mode=mode,
                job=self.job,
                location=self._location,
                detector=detector,
                confidence=confidence,
                evidence=evidence(self.command.text),
                attributes=freeze_attributes({"cli": self.command.tokens[0]}),
            )
        )

    def flow(self, source: Dataset, target: Dataset, detector: str) -> None:
        self.findings.flows.append(Flow(source, target, self.job, self._location, detector, Confidence.HIGH))


def _commands(script: str, first_line: int) -> Iterator[_Command]:
    joined = _CONTINUATION.sub(" ", script)
    line_numbers = _line_map(script)
    for index, raw in enumerate(joined.split("\n")):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        for segment in re.split(r"\s*(?:&&|\|\||;|\|)\s*", line):
            try:
                tokens = tuple(shlex.split(segment, comments=True, posix=True))
            except ValueError:
                tokens = tuple(segment.split())
            tokens = _strip_prefixes(tokens)
            if tokens:
                yield _Command(tokens, first_line + line_numbers[min(index, len(line_numbers) - 1)], segment)


def _line_map(script: str) -> list[int]:
    """Logical line index -> physical line offset (backslash continuations collapse lines)."""
    mapping: list[int] = []
    physical = 0
    for logical in _CONTINUATION.sub("\x00", script).split("\n"):
        mapping.append(physical)
        physical += logical.count("\x00") + 1
    return mapping


def _strip_prefixes(tokens: tuple[str, ...]) -> tuple[str, ...]:
    index = 0
    while index < len(tokens) and _is_prefix(tokens[index]):
        index += 1
    return tokens[index:]


def _is_prefix(token: str) -> bool:
    """``sudo``, ``env`` or ``VAR=value`` assignments preceding the actual program."""
    return token in {"sudo", "exec", "time", "nohup", "env"} or ("=" in token and not token.startswith("-"))


def _flag_value(tokens: Sequence[str], flags: Sequence[str]) -> str | None:
    for index, token in enumerate(tokens):
        for flag in flags:
            if token == flag and index + 1 < len(tokens):
                return tokens[index + 1]
            if flag.startswith("--") and token.startswith(flag + "="):
                return token.split("=", 1)[1]
    return None


class ShellExtractor(Extractor):
    name = "shell"
    priority = 20

    def supports(self, file: SourceFile, head: str) -> bool:
        return file.language is Language.SHELL

    def extract(self, file: SourceFile, content: str) -> ExtractionResult:
        result = self.new_result(file)
        analyzer = ShellCommandAnalyzer(self.context.resolver, self.context.sql, self.context.classifier)
        findings = analyzer.analyze(content, self.job(file), file.relative_path)
        result.accesses.extend(findings.accesses)
        result.flows.extend(findings.flows)
        return result.deduplicated()
