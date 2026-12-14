"""Interpreters for well-known configuration documents (infrastructure, connectors, tools)."""

from lineage_scanner.extractors.manifests.base import Findings, Interpreter, Part, Tagged, plain
from lineage_scanner.extractors.manifests.cloudformation import CloudFormationInterpreter
from lineage_scanner.extractors.manifests.compose import ComposeInterpreter
from lineage_scanner.extractors.manifests.dag_factory import DagFactoryInterpreter
from lineage_scanner.extractors.manifests.dbt import DbtPropertiesInterpreter
from lineage_scanner.extractors.manifests.kafka_connect import KafkaConnectInterpreter
from lineage_scanner.extractors.manifests.kubernetes import KubernetesInterpreter
from lineage_scanner.extractors.manifests.stepfunctions import StateMachineInterpreter

DEFAULT_INTERPRETERS: tuple[Interpreter, ...] = (
    CloudFormationInterpreter(),
    KubernetesInterpreter(),
    KafkaConnectInterpreter(),
    StateMachineInterpreter(),
    DagFactoryInterpreter(),
    ComposeInterpreter(),
    DbtPropertiesInterpreter(),
)
"""First match wins, per document."""

__all__ = ["DEFAULT_INTERPRETERS", "Findings", "Interpreter", "Part", "Tagged", "plain"]
