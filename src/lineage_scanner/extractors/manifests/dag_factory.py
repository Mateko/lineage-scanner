"""Airflow DAGs declared in YAML for `dag-factory <https://github.com/astronomer/dag-factory>`_.

Each top-level key is a DAG id (``default`` holds shared settings); its ``tasks`` - a list of mappings with
``task_id`` (dag-factory 1.x) or a mapping keyed by task id (0.x) - name an ``operator`` by import path and pass
every other key to it as a keyword argument. Tasks become jobs ``<dag_id>.<task_id>`` (``<group>.<task_id>`` for
tasks with a ``task_group_name``, as Airflow prefixes them) whose upstream tasks are their ``dependencies``.
What a task touches is found the way the operator call would be in Python: its arguments go through the code
rules (SQL operators, transfer operators, HTTP operators ...), and a ``bash_command`` through the shell analysis.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from typing import Any, Final

from lineage_scanner.analysis.code.model import Argument, CallSite, CodeModel
from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.models import Job
from lineage_scanner.extractors.manifests.base import Findings, Interpreter, Part, mappings, text
from lineage_scanner.extractors.shell import ShellCommandAnalyzer

_RESERVED: Final = frozenset({"default", "defaults"})
_TASK_KEYS: Final = frozenset({"task_id", "operator", "decorator", "dependencies", "task_group_name"})


def _tasks(dag: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The tasks of a DAG in either format, each with its ``task_id``."""
    found = dag.get("tasks")
    if isinstance(found, list):
        return [dict(task) for task in mappings(found) if text(task.get("task_id"))]
    if isinstance(found, Mapping):
        return [{"task_id": str(task_id), **task} for task_id, task in found.items() if isinstance(task, Mapping)]
    return []


def is_dag_factory(document: Mapping[str, Any]) -> bool:
    dags = [value for key, value in document.items() if key not in _RESERVED and isinstance(value, Mapping)]
    return bool(dags) and any(
        any(text(task.get("operator")) or text(task.get("decorator")) for task in _tasks(dag)) for dag in dags
    )


class DagFactoryInterpreter(Interpreter):
    name = "dag-factory"

    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool:
        return is_dag_factory(document)

    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        file_job = findings.file_job()
        for dag_id, dag in document.items():
            if dag_id in _RESERVED or not isinstance(dag, Mapping):
                continue
            tasks = _tasks(dag)
            if not tasks:
                continue
            parent = Job(file_job.namespace, str(dag_id), file_job.language, path=findings.file.relative_path)
            if all(existing.id != parent.id for existing in findings.result.jobs):
                findings.result.jobs.append(parent)
            names = {text(t["task_id"]): _qualified(t) for t in tasks}
            groups: dict[str, list[str]] = {}
            for task in tasks:
                if text(task.get("task_group_name")):
                    groups.setdefault(text(task.get("task_group_name")), []).append(names[text(task["task_id"])])
            for task in tasks:
                upstream = sorted({u for d in _dependencies(task) for u in groups.get(d, [names.get(d, d)])})
                job = Job(
                    file_job.namespace, f"{dag_id}.{names[text(task['task_id'])]}", file_job.language,
                    path=findings.file.relative_path, parent=str(dag_id),
                    upstream=tuple(f"{dag_id}.{u}" for u in upstream),
                )  # fmt: skip
                with findings.job(job), findings.unit(job.name):
                    _analyze(task, job, findings)
        return ()


def _qualified(task: Mapping[str, Any]) -> str:
    group = text(task.get("task_group_name"))
    return f"{group}.{text(task['task_id'])}" if group else text(task["task_id"])


def _dependencies(task: Mapping[str, Any]) -> Iterator[str]:
    found = task.get("dependencies")
    if isinstance(found, list):
        yield from (text(item) for item in found if text(item))


def _analyze(task: Mapping[str, Any], job: Job, findings: Findings) -> None:
    """The operator call the task stands for, through the code rules; ``bash_command`` through the shell."""
    line = findings.line(f"task_id: {text(task['task_id'])}", f"{text(task['task_id'])}:")
    operator = text(task.get("operator"))
    if operator:
        arguments = tuple(
            Argument(text(value), keyword=str(key), line=line)
            for key, value in task.items()
            if key not in _TASK_KEYS and text(value)
        )  # fmt: skip
        model = CodeModel("yaml", calls=[CallSite(1, operator, arguments, line, text=f"{operator}(...)")])
        found = findings.context.code.analyze(model, job, findings.file.relative_path)
        findings.result.accesses.extend(findings.within_unit(a) for a in found.accesses)
        findings.result.flows.extend(found.flows)
    command = text(task.get("bash_command"))
    if command:
        context = findings.context
        shell = ShellCommandAnalyzer(context.resolver, context.sql, context.classifier)
        found_shell = shell.analyze(command, job, findings.file.relative_path, first_line=line)
        findings.result.accesses.extend(findings.within_unit(a) for a in found_shell.accesses)
        findings.result.flows.extend(found_shell.flows)
