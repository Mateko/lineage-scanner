"""AWS Step Functions state machines (Amazon States Language): orchestration and the data each state touches.

A state machine is a graph of states. Every ``Task`` state - and a ``Map`` state that reads or writes S3 itself
(``ItemReader`` / ``ResultWriter``) - becomes a job ``<state machine>.<state>`` whose parent is the state
machine and whose upstream jobs are the nearest such states before it: transitions (``Next``, ``Choices``,
``Default``, ``Catch``) are followed through ``Choice``, ``Pass`` and ``Wait`` states, into ``Parallel``
branches and ``Map`` iterators and out of them - the shape the Airflow interpreter gives DAG tasks.

What a task touches follows from its service integration (``Resource``: optimized ``arn:aws:states:::athena:
startQueryExecution.sync`` or AWS SDK ``arn:aws:states:::aws-sdk:s3:copyObject``) and its ``Parameters``
(``Arguments`` in JSONata): Athena and Redshift Data SQL, S3 objects, DynamoDB items, SQS messages, SNS
publishes, EventBridge events, Kinesis and Firehose records, HTTP endpoints. Values only known at run time -
JSONPath ``"Key.$"`` fields, JSONata ``{% ... %}`` expressions - are not datasets.

Definitions are found in standalone ``*.asl.json`` / ``*.asl.yaml`` files (:class:`StateMachineInterpreter`),
CloudFormation / SAM templates and Terraform; ``${Name}`` placeholders the deployment substitutes
(``DefinitionSubstitutions``) are filled in when known and otherwise named like other placeholders
(``{Name}``).
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, Final

import yaml

from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.cloud import cloud_dataset, from_arn, from_sqs_url, is_arn
from lineage_scanner.domain.models import AccessMode, Dataset, DatasetKind, Job
from lineage_scanner.extractors.manifests.base import Findings, Interpreter, Part, mappings, text

K = DatasetKind
DETECTOR: Final = "stepfunctions"
_INTEGRATION: Final = re.compile(
    r"^arn:[\w\-]+:states:::(?:aws-sdk:)?(?P<service>[\w\-]+):(?P<action>[\w\-]+?)(?:\.(?:sync|waitForTaskToken))?(?::\d+)?$"
)
_LAMBDA: Final = re.compile(r"^arn:[\w\-]+:lambda:")
_SUBSTITUTION: Final = re.compile(r"\$\{([^}]+)\}")
_CONTAINERS: Final = frozenset({"Parallel", "Map"})


def is_state_machine(document: object) -> bool:
    return isinstance(document, Mapping) and isinstance(document.get("States"), Mapping) and "StartAt" in document


def load_definition(content: str, substitutions: Mapping[str, str] | None = None) -> Mapping[str, Any] | None:
    """A definition from JSON / YAML text, ``${Name}`` placeholders substituted first."""
    if substitutions:
        content = substitute(content, substitutions)
    try:
        document = json.loads(content)
    except ValueError:
        try:
            document = yaml.safe_load(content)
        except yaml.YAMLError:
            return None
    return document if is_state_machine(document) else None


def _has_placeholders(node: object) -> bool:
    if isinstance(node, str):
        return _SUBSTITUTION.search(node) is not None
    if isinstance(node, Mapping):
        return any(_has_placeholders(value) for value in node.values())
    if isinstance(node, list):
        return any(_has_placeholders(item) for item in node)
    return False


def substitute(node: Any, substitutions: Mapping[str, str]) -> Any:
    """Replace ``${Name}`` placeholders (``DefinitionSubstitutions``) in every string of ``node``."""
    if isinstance(node, str):
        return _SUBSTITUTION.sub(lambda m: substitutions.get(m.group(1), m.group(0)), node)
    if isinstance(node, Mapping):
        return {key: substitute(value, substitutions) for key, value in node.items()}
    if isinstance(node, list):
        return [substitute(item, substitutions) for item in node]
    return node


class StateMachineInterpreter(Interpreter):
    """A standalone Amazon States Language document (``order.asl.json``): its name is the file's."""

    name = "stepfunctions"

    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool:
        return is_state_machine(document)

    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        """Analyse a final definition; one with ``${Name}`` placeholders is a template its deployer fills in
        (SAM ``DefinitionUri`` + ``DefinitionSubstitutions``, Terraform ``templatefile``) and is analysed there."""
        if not _has_placeholders(document):
            analyze(document, PurePosixPath(findings.file.relative_path).name.split(".", 1)[0], findings)
        return ()


# ------------------------------------------------------------------ graph


@dataclass(frozen=True, slots=True)
class _State:
    name: str
    raw: str
    definition: Mapping[str, Any]

    @property
    def kind(self) -> str:
        return text(self.definition.get("Type"))

    @property
    def is_job(self) -> bool:
        if self.kind == "Task":
            return True
        return self.kind == "Map" and any(isinstance(self.definition.get(k), Mapping)
                                          for k in ("ItemReader", "ResultWriter"))  # fmt: skip


class _Graph:
    """States of a machine, nested ones included, and the transitions between them."""

    def __init__(self, definition: Mapping[str, Any]) -> None:
        self.states: dict[str, _State] = {}
        self._successors: dict[str, set[str]] = defaultdict(set)
        self._scope(definition, "")

    def _scope(self, machine: Mapping[str, Any], parent: str) -> tuple[list[str], list[str]]:
        """Register the states of a (sub-)machine; its entry and exit states."""
        states = machine.get("States")
        if not isinstance(states, Mapping):
            return [], []
        names = {str(raw): self._unique(str(raw), parent) for raw in states}
        exits: list[str] = []
        for raw, definition in states.items():
            if not isinstance(definition, Mapping):
                continue
            name = names[str(raw)]
            state = _State(name, str(raw), definition)
            self.states[name] = state
            targets = [names[t] for t in _transitions(definition) if t in names]
            ends = [name]
            if state.kind in _CONTAINERS:
                inner_ends: list[str] = []
                for branch in _branches(definition):
                    entries, branch_ends = self._scope(branch, name)
                    self._successors[name].update(entries)
                    inner_ends.extend(branch_ends)
                ends = inner_ends or ends
            for end in ends:
                self._successors[end].update(targets)
            if definition.get("End") is True or state.kind in {"Succeed", "Fail"}:
                exits.extend(ends)
        start = names.get(text(machine.get("StartAt")))
        return ([start] if start else []), exits

    def _unique(self, raw: str, parent: str) -> str:
        """State names are unique within a machine; nested names that collide get their parent's as prefix."""
        return raw if raw not in self.states and raw != parent else f"{parent}.{raw}"

    def upstream(self, name: str) -> list[str]:
        """The nearest job states before ``name`` (through states that are not jobs)."""
        predecessors: dict[str, set[str]] = defaultdict(set)
        for source, targets in self._successors.items():
            for target in targets:
                predecessors[target].add(source)
        found: list[str] = []
        seen = {name}
        pending = list(predecessors[name])
        while pending:
            current = pending.pop()
            if current in seen:
                continue
            seen.add(current)
            if self.states.get(current) is not None and self.states[current].is_job:
                found.append(current)
            else:
                pending.extend(predecessors[current])
        return sorted(found)


def _transitions(state: Mapping[str, Any]) -> Iterator[str]:
    yield from (text(state.get(key)) for key in ("Next", "Default") if text(state.get(key)))
    for branch in (*mappings(state.get("Choices")), *mappings(state.get("Catch"))):
        if text(branch.get("Next")):
            yield text(branch.get("Next"))


def _branches(state: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
    yield from mappings(state.get("Branches"))
    for key in ("ItemProcessor", "Iterator"):
        if isinstance(state.get(key), Mapping):
            yield state[key]


# ------------------------------------------------------------------ analysis


def analyze(
    definition: Mapping[str, Any], machine: str, findings: Findings, line: int = 0, *, inline: bool = True
) -> None:
    """Record the state machine's task jobs and what each one reads and writes.

    ``inline``: the definition is written in this file, so its states can be located; otherwise (a file the
    document points to) findings are reported at ``line``.
    """
    graph = _Graph(definition)
    file_job = findings.file_job()
    parent = Job(file_job.namespace, machine, file_job.language, path=findings.file.relative_path)
    if all(existing.id != parent.id for existing in findings.result.jobs):
        findings.result.jobs.append(parent)
    for state in graph.states.values():
        if not state.is_job:
            continue
        job = Job(
            file_job.namespace, f"{machine}.{state.name}", file_job.language, path=findings.file.relative_path,
            parent=machine, upstream=tuple(f"{machine}.{u}" for u in graph.upstream(state.name)),
        )  # fmt: skip
        state_line = findings.key_line(state.raw) if inline and state.raw in findings.content else line or 1
        with findings.job(job), findings.unit(f"{machine}/{state.name}"):
            _Task(state, findings, state_line).record()


class _Task:
    def __init__(self, state: _State, findings: Findings, line: int) -> None:
        self.state = state
        self.findings = findings
        self.line = line
        self.resolver = findings.context.resolver
        self.attributes = {"state_machine_state": state.name, "state_type": state.kind}

    def record(self) -> None:
        definition = self.state.definition
        if self.state.kind == "Map":
            self._io(definition.get("ItemReader"), AccessMode.READ)
            self._io(definition.get("ResultWriter"), AccessMode.WRITE)
            return
        resource = text(definition.get("Resource"))
        match = _INTEGRATION.match(resource)
        if match is None:
            return  # a Lambda function or activity ARN: compute, not data
        action = match.group("action")
        handler = _HANDLERS.get((match.group("service").lower(), action[:1].lower() + action[1:]))
        if handler is not None:
            handler(self, _arguments(definition))

    def _io(self, node: object, mode: AccessMode) -> None:
        """A Distributed Map ``ItemReader`` / ``ResultWriter``: S3 objects listed, read or written."""
        if not isinstance(node, Mapping):
            return
        arguments = _arguments(node)
        bucket = static(arguments.get("Bucket"))
        key = static(arguments.get("Key")) or static(arguments.get("Prefix"))
        if bucket:
            self.touch(cloud_dataset("s3", f"{bucket}/{key}".rstrip("/"), K.OBJECT_STORE), mode)

    # ------------------------------------------------------------ record
    def touch(self, dataset: Dataset | None, mode: AccessMode) -> None:
        if dataset is not None:
            self.findings.access(dataset, mode, self.line, detector=DETECTOR, snippet=self.snippet,
                                 attributes=self.attributes)  # fmt: skip

    def move(self, source: Dataset | None, target: Dataset | None) -> None:
        if source is not None and target is not None:
            self.findings.transfer(source, target, self.line, detector=DETECTOR, snippet=self.snippet,
                                   attributes=self.attributes)  # fmt: skip

    def sql(self, sql: str, *, system: str, dialect: str) -> None:
        if sql:
            self.findings.sql(sql, self.line, detector=DETECTOR, system=system, dialect=dialect, relative=False)

    @property
    def snippet(self) -> str:
        return f"{self.state.name}: {text(self.state.definition.get('Resource')) or self.state.kind}"

    def named(self, value: str, system: str, kind: DatasetKind) -> Dataset | None:
        """A resource named by name or ARN."""
        if not value:
            return None
        if is_arn(value):
            return from_arn(value)
        return Dataset(system, value, kind)


def _arguments(state: Mapping[str, Any]) -> Mapping[str, Any]:
    arguments = state.get("Arguments") if isinstance(state.get("Arguments"), Mapping) else state.get("Parameters")
    return arguments if isinstance(arguments, Mapping) else {}


def static(value: object) -> str:
    """A value known before the execution starts (JSONata ``{% %}`` and unresolved placeholders excluded)."""
    rendered = text(value)
    if not rendered or rendered.startswith("{%"):
        return ""
    return _SUBSTITUTION.sub(lambda m: "{" + m.group(1) + "}", rendered)


# ------------------------------------------------------------------ integrations

_Handler = Callable[[_Task, Mapping[str, Any]], None]


def _athena(task: _Task, arguments: Mapping[str, Any]) -> None:
    task.sql(static(arguments.get("QueryString")), system="glue", dialect="athena")


def _redshift(task: _Task, arguments: Mapping[str, Any]) -> None:
    for sql in [arguments.get("Sql"), *(arguments.get("Sqls") or [])]:
        task.sql(static(sql), system="redshift", dialect="redshift")


def _dynamodb(mode: AccessMode) -> _Handler:
    def handle(task: _Task, arguments: Mapping[str, Any]) -> None:
        names = [static(arguments.get("TableName"))]
        requests = arguments.get("RequestItems")
        names += [str(name) for name in requests] if isinstance(requests, Mapping) else []
        for item in mappings(arguments.get("TransactItems")):
            names += [static(lookup_any(item, "TableName"))]
        for name in names:
            task.touch(task.named(name, "dynamodb", K.TABLE), mode)

    return handle


def lookup_any(node: Mapping[str, Any], key: str) -> object:
    """``key`` in ``node`` or in one of its nested mappings (``TransactItems[].Put.TableName``)."""
    if key in node:
        return node[key]
    return next((value[key] for value in node.values() if isinstance(value, Mapping) and key in value), None)


def _s3_object(arguments: Mapping[str, Any]) -> Dataset | None:
    bucket = static(arguments.get("Bucket"))
    key = static(arguments.get("Key")) or static(arguments.get("Prefix"))
    return cloud_dataset("s3", f"{bucket}/{key}".rstrip("/"), K.OBJECT_STORE) if bucket else None


def _s3(mode: AccessMode) -> _Handler:
    def handle(task: _Task, arguments: Mapping[str, Any]) -> None:
        task.touch(_s3_object(arguments), mode)

    return handle


def _s3_copy(task: _Task, arguments: Mapping[str, Any]) -> None:
    source = static(arguments.get("CopySource")).lstrip("/")
    task.move(cloud_dataset("s3", source, K.OBJECT_STORE) if source else None, _s3_object(arguments))


def _queue(task: _Task, arguments: Mapping[str, Any], mode: AccessMode) -> None:
    url = static(arguments.get("QueueUrl"))
    task.touch(from_sqs_url(url) or task.resolver.from_uri(url) if url else None, mode)


def _topic(task: _Task, arguments: Mapping[str, Any]) -> None:
    task.touch(task.named(static(arguments.get("TopicArn")), "sns", K.STREAM), AccessMode.WRITE)


def _events(task: _Task, arguments: Mapping[str, Any]) -> None:
    for entry in mappings(arguments.get("Entries")):
        bus = static(entry.get("EventBusName")) or "default"
        task.touch(task.named(bus, "eventbridge", K.STREAM), AccessMode.WRITE)


def _stream(system: str, *keys: str) -> _Handler:
    def handle(task: _Task, arguments: Mapping[str, Any]) -> None:
        name = next((static(arguments.get(k)) for k in keys if static(arguments.get(k))), "")
        task.touch(task.named(name, system, K.STREAM), AccessMode.WRITE)

    return handle


def _http(task: _Task, arguments: Mapping[str, Any]) -> None:
    endpoint = static(arguments.get("ApiEndpoint"))
    method = (static(arguments.get("Method")) or "GET").upper()
    task.touch(task.resolver.from_uri(endpoint) if endpoint else None,
               AccessMode.READ if method in {"GET", "HEAD"} else AccessMode.WRITE)  # fmt: skip


R, W = AccessMode.READ, AccessMode.WRITE
_HANDLERS: Final[dict[tuple[str, str], _Handler]] = {
    ("athena", "startQueryExecution"): _athena,
    ("redshiftdata", "executeStatement"): _redshift,
    ("redshiftdata", "batchExecuteStatement"): _redshift,
    **{("dynamodb", action): _dynamodb(R) for action in ("getItem", "query", "scan", "batchGetItem")},
    **{
        ("dynamodb", action): _dynamodb(W)
        for action in ("putItem", "updateItem", "deleteItem", "batchWriteItem", "transactWriteItems")
    },
    **{("s3", action): _s3(R) for action in ("getObject", "headObject", "listObjectsV2", "selectObjectContent")},
    **{("s3", action): _s3(W) for action in ("putObject", "deleteObject", "deleteObjects")},
    ("s3", "copyObject"): _s3_copy,
    ("sqs", "sendMessage"): lambda task, arguments: _queue(task, arguments, W),
    ("sqs", "sendMessageBatch"): lambda task, arguments: _queue(task, arguments, W),
    ("sqs", "receiveMessage"): lambda task, arguments: _queue(task, arguments, R),
    ("sns", "publish"): _topic,
    ("sns", "publishBatch"): _topic,
    ("events", "putEvents"): _events,
    ("eventbridge", "putEvents"): _events,
    ("kinesis", "putRecord"): _stream("kinesis", "StreamName", "StreamARN"),
    ("kinesis", "putRecords"): _stream("kinesis", "StreamName", "StreamARN"),
    ("firehose", "putRecord"): _stream("firehose", "DeliveryStreamName"),
    ("firehose", "putRecordBatch"): _stream("firehose", "DeliveryStreamName"),
    ("http", "invoke"): _http,
}
