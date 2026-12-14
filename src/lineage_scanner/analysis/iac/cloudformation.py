"""AWS CloudFormation / SAM templates: evaluation of intrinsic functions.

``!Ref Bucket`` and ``!GetAtt Queue.Arn`` resolve to the resource they name, ``!Sub`` / ``!Join`` are rendered
with parameter defaults and resource names, so ``arn:aws:s3:::${Bucket}/raw/*`` renders with the bucket's
physical name. Physical names follow the resource's name property; CloudFormation generates the others, so the
logical id is their only stable identity.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final

from lineage_scanner.analysis.iac.documents import Tagged, lookup, text
from lineage_scanner.domain.models import DatasetKind

K = DatasetKind
PSEUDO: Final = {
    "AWS::Region": "{region}", "AWS::AccountId": "{account}", "AWS::Partition": "aws", "AWS::StackName": "{stack}",
    "AWS::StackId": "{stack}", "AWS::URLSuffix": "amazonaws.com", "AWS::NoValue": "",
}  # fmt: skip
SUB: Final = re.compile(r"\$\{([^!}][^}]*)\}")


@dataclass(frozen=True, slots=True)
class Store:
    kind: DatasetKind
    system: str  # `{Property}` = engine taken from that property
    name: tuple[str, ...]  # property paths tried in order; `A+B` joins two with "."


STORES: Final[dict[str, Store]] = {
    "AWS::S3::Bucket": Store(K.OBJECT_STORE, "s3", ("BucketName",)),
    "AWS::DynamoDB::Table": Store(K.TABLE, "dynamodb", ("TableName",)),
    "AWS::DynamoDB::GlobalTable": Store(K.TABLE, "dynamodb", ("TableName",)),
    "AWS::Serverless::SimpleTable": Store(K.TABLE, "dynamodb", ("TableName",)),
    "AWS::Kinesis::Stream": Store(K.STREAM, "kinesis", ("Name",)),
    "AWS::KinesisFirehose::DeliveryStream": Store(K.STREAM, "firehose", ("DeliveryStreamName",)),
    "AWS::SQS::Queue": Store(K.QUEUE, "sqs", ("QueueName",)),
    "AWS::SNS::Topic": Store(K.STREAM, "sns", ("TopicName",)),
    "AWS::MSK::Cluster": Store(K.STREAM, "kafka", ("ClusterName",)),
    "AWS::MSK::ServerlessCluster": Store(K.STREAM, "kafka", ("ClusterName",)),
    "AWS::Glue::Database": Store(K.DATABASE, "glue", ("DatabaseInput.Name",)),
    "AWS::Glue::Table": Store(K.TABLE, "glue", ("DatabaseName+TableInput.Name",)),
    "AWS::RDS::DBInstance": Store(K.DATABASE, "{Engine}", ("DBInstanceIdentifier", "DBName")),
    "AWS::RDS::DBCluster": Store(K.DATABASE, "{Engine}", ("DBClusterIdentifier", "DatabaseName")),
    "AWS::Redshift::Cluster": Store(K.DATABASE, "redshift", ("ClusterIdentifier", "DBName")),
    "AWS::RedshiftServerless::Namespace": Store(K.DATABASE, "redshift", ("NamespaceName", "DbName")),
    "AWS::DocDB::DBCluster": Store(K.DATABASE, "mongodb", ("DBClusterIdentifier",)),
    "AWS::Neptune::DBCluster": Store(K.DATABASE, "neptune", ("DBClusterIdentifier",)),
    "AWS::ElastiCache::ReplicationGroup": Store(K.DATABASE, "redis", ("ReplicationGroupId",)),
    "AWS::ElastiCache::CacheCluster": Store(K.DATABASE, "redis", ("ClusterName",)),
    "AWS::OpenSearchService::Domain": Store(K.DATABASE, "opensearch", ("DomainName",)),
    "AWS::Elasticsearch::Domain": Store(K.DATABASE, "opensearch", ("DomainName",)),
    "AWS::Timestream::Database": Store(K.DATABASE, "timestream", ("DatabaseName",)),
    "AWS::Timestream::Table": Store(K.TABLE, "timestream", ("DatabaseName+TableName",)),
    "AWS::Events::EventBus": Store(K.STREAM, "eventbridge", ("Name",)),
}


def is_template(document: Mapping[str, Any]) -> bool:
    """A CloudFormation / SAM template (format version, or resources of ``AWS::`` / ``Custom::`` types)."""
    if "AWSTemplateFormatVersion" in document:
        return True
    resources = document.get("Resources")
    return isinstance(resources, Mapping) and any(
        isinstance(r, Mapping) and text(r.get("Type")).startswith(("AWS::", "Custom::")) for r in resources.values()
    )


def intrinsics(node: object) -> Any:
    """YAML short forms as their JSON equivalents: ``!Ref X`` -> ``{"Ref": "X"}``, ``!GetAtt A.B`` ..."""
    if isinstance(node, Tagged):
        name, value = node.tag.lstrip("!"), intrinsics(node.value)
        if name == "Ref":
            return {"Ref": value}
        if name == "Condition":
            return {"Condition": value}
        if name == "GetAtt" and isinstance(value, str):
            return {"Fn::GetAtt": value.split(".", 1)}
        return {f"Fn::{name}": value}
    if isinstance(node, Mapping):
        return {key: intrinsics(value) for key, value in node.items()}
    if isinstance(node, list):
        return [intrinsics(item) for item in node]
    return node


def intrinsic(node: object) -> tuple[str, Any] | None:
    if isinstance(node, Mapping) and len(node) == 1:
        key, argument = next(iter(node.items()))
        if key == "Ref" or str(key).startswith("Fn::"):
            return str(key), argument
    return None


def get_att(argument: object) -> tuple[str, str]:
    if isinstance(argument, list) and argument:
        return text(argument[0]), text(argument[1]) if len(argument) > 1 else ""
    lid, _, attribute = text(argument).partition(".")
    return lid, attribute


class CloudFormationTemplate:
    """A template's parameters and resources, and the rendering of property values."""

    def __init__(self, document: Mapping[str, Any]) -> None:
        self.document = document
        parameters = document.get("Parameters")
        self.parameters = (
            {name: spec.get("Default") for name, spec in parameters.items() if isinstance(spec, Mapping)}
            if isinstance(parameters, Mapping)
            else {}
        )
        resources = document.get("Resources")
        self.resources: dict[str, Mapping[str, Any]] = (
            {str(lid): r for lid, r in resources.items() if isinstance(r, Mapping)}
            if isinstance(resources, Mapping)
            else {}
        )
        self._names: dict[str, str] = {}
        self._resolving: set[str] = set()

    def properties(self, lid: str) -> Mapping[str, Any]:
        properties = self.resources.get(lid, {}).get("Properties")
        return properties if isinstance(properties, Mapping) else {}

    def kind(self, lid: str) -> str:
        return text(self.resources.get(lid, {}).get("Type"))

    def value(self, node: object) -> str:
        """Render a property value as text."""
        call = intrinsic(node)
        if call is None:
            return text(node)
        function, argument = call
        match function:
            case "Ref":
                return self._ref(text(argument))
            case "Fn::GetAtt":
                lid, attribute = get_att(argument)
                if lid in self.resources and self.kind(lid) in STORES:
                    return self.name(lid)
                return f"{{{lid}.{attribute}}}"
            case "Fn::Sub":
                return self._sub(argument)
            case "Fn::Join" if isinstance(argument, list) and len(argument) == 2 and isinstance(argument[1], list):
                return text(argument[0]).join(self.value(item) for item in argument[1])
            case "Fn::Select" if isinstance(argument, list) and len(argument) == 2 and isinstance(argument[1], list):
                index = int(text(argument[0]) or 0) if text(argument[0]).isdigit() else 0
                return self.value(argument[1][index]) if index < len(argument[1]) else ""
            case "Fn::If" if isinstance(argument, list) and len(argument) == 3:
                return self.value(argument[1])
            case "Fn::ImportValue":
                return f"{{{self.value(argument)}}}"
            case "Fn::FindInMap" if isinstance(argument, list) and len(argument) == 3:
                found = lookup(self.document.get("Mappings"), ".".join(self.value(a) for a in argument))
                return text(found)
            case _:
                return ""

    def _ref(self, target: str) -> str:
        if target in PSEUDO:
            return PSEUDO[target]
        if target in self.parameters:
            return text(self.parameters[target]) or f"{{{target}}}"
        if target in self.resources:
            return self.name(target) if self.kind(target) in STORES else target
        return f"{{{target}}}"

    def _sub(self, argument: object) -> str:
        template, variables = (argument[0], argument[1]) if isinstance(argument, list) and len(argument) == 2 else (
            argument, {})  # fmt: skip
        variables = variables if isinstance(variables, Mapping) else {}

        def substitute(match: re.Match[str]) -> str:
            name = match.group(1)
            if name in variables:
                return self.value(variables[name])
            if "." in name and name.split(".", 1)[0] in self.resources:
                return self.value({"Fn::GetAtt": name.split(".", 1)})
            return self._ref(name)

        return SUB.sub(substitute, text(template)).replace("${!", "${")

    def name(self, lid: str) -> str:
        """Physical name of a data store; the logical id when CloudFormation generates it."""
        if lid in self._names:
            return self._names[lid]
        if lid in self._resolving:
            return lid
        self._resolving.add(lid)
        store = STORES[self.kind(lid)]
        properties = self.properties(lid)
        name = lid
        for path in store.name:
            parts = [self.value(lookup(properties, step)) for step in path.split("+")]
            if all(parts):
                name = ".".join(parts)
                break
        self._resolving.discard(lid)
        self._names[lid] = name
        return name
