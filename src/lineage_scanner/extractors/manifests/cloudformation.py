"""AWS CloudFormation and SAM templates: data stores, the pipes between them and who may use them.

Intrinsic functions are evaluated against the template: ``!Ref Bucket`` and ``!GetAtt Queue.Arn`` resolve
to the resource they name, ``!Sub`` / ``!Join`` are rendered with parameter defaults and resource names, so
``arn:aws:s3:::${Bucket}/raw/*`` becomes ``s3://<bucket>/raw``. Resources that move data - Firehose
delivery streams, EventBridge Pipes and rules, SNS subscriptions, S3 notifications, Glue crawlers and
tables - become flows; Lambda event sources and SAM events become reads by the function; IAM grants become
references that carry the permission (a grant is not proof of use, so it never produces a flow).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any, Final

from lineage_scanner.discovery.files import SourceFile
from lineage_scanner.domain.cloud import cloud_dataset, engine_system
from lineage_scanner.domain.models import AccessMode, Confidence, Dataset, DatasetKind
from lineage_scanner.extractors.manifests.base import (
    Findings,
    Interpreter,
    Part,
    Tagged,
    lookup,
    mappings,
    split_list,
    text,
)

K = DatasetKind
_PSEUDO: Final = {
    "AWS::Region": "{region}", "AWS::AccountId": "{account}", "AWS::Partition": "aws", "AWS::StackName": "{stack}",
    "AWS::StackId": "{stack}", "AWS::URLSuffix": "amazonaws.com", "AWS::NoValue": "",
}  # fmt: skip
_SUB: Final = re.compile(r"\$\{([^!}][^}]*)\}")


@dataclass(frozen=True, slots=True)
class _Store:
    kind: DatasetKind
    system: str  # `{Property}` = engine taken from that property
    name: tuple[str, ...]  # property paths tried in order; `A+B` joins two with "."


_STORES: Final[dict[str, _Store]] = {
    "AWS::S3::Bucket": _Store(K.OBJECT_STORE, "s3", ("BucketName",)),
    "AWS::DynamoDB::Table": _Store(K.TABLE, "dynamodb", ("TableName",)),
    "AWS::DynamoDB::GlobalTable": _Store(K.TABLE, "dynamodb", ("TableName",)),
    "AWS::Serverless::SimpleTable": _Store(K.TABLE, "dynamodb", ("TableName",)),
    "AWS::Kinesis::Stream": _Store(K.STREAM, "kinesis", ("Name",)),
    "AWS::KinesisFirehose::DeliveryStream": _Store(K.STREAM, "firehose", ("DeliveryStreamName",)),
    "AWS::SQS::Queue": _Store(K.QUEUE, "sqs", ("QueueName",)),
    "AWS::SNS::Topic": _Store(K.STREAM, "sns", ("TopicName",)),
    "AWS::MSK::Cluster": _Store(K.STREAM, "kafka", ("ClusterName",)),
    "AWS::MSK::ServerlessCluster": _Store(K.STREAM, "kafka", ("ClusterName",)),
    "AWS::Glue::Database": _Store(K.DATABASE, "glue", ("DatabaseInput.Name",)),
    "AWS::Glue::Table": _Store(K.TABLE, "glue", ("DatabaseName+TableInput.Name",)),
    "AWS::RDS::DBInstance": _Store(K.DATABASE, "{Engine}", ("DBInstanceIdentifier", "DBName")),
    "AWS::RDS::DBCluster": _Store(K.DATABASE, "{Engine}", ("DBClusterIdentifier", "DatabaseName")),
    "AWS::Redshift::Cluster": _Store(K.DATABASE, "redshift", ("ClusterIdentifier", "DBName")),
    "AWS::RedshiftServerless::Namespace": _Store(K.DATABASE, "redshift", ("NamespaceName", "DbName")),
    "AWS::DocDB::DBCluster": _Store(K.DATABASE, "mongodb", ("DBClusterIdentifier",)),
    "AWS::Neptune::DBCluster": _Store(K.DATABASE, "neptune", ("DBClusterIdentifier",)),
    "AWS::ElastiCache::ReplicationGroup": _Store(K.DATABASE, "redis", ("ReplicationGroupId",)),
    "AWS::ElastiCache::CacheCluster": _Store(K.DATABASE, "redis", ("ClusterName",)),
    "AWS::OpenSearchService::Domain": _Store(K.DATABASE, "opensearch", ("DomainName",)),
    "AWS::Elasticsearch::Domain": _Store(K.DATABASE, "opensearch", ("DomainName",)),
    "AWS::Timestream::Database": _Store(K.DATABASE, "timestream", ("DatabaseName",)),
    "AWS::Timestream::Table": _Store(K.TABLE, "timestream", ("DatabaseName+TableName",)),
    "AWS::Events::EventBus": _Store(K.STREAM, "eventbridge", ("Name",)),
}
_FUNCTIONS: Final = frozenset({"AWS::Lambda::Function", "AWS::Serverless::Function"})
_SAM_EVENTS: Final = {"S3": "Bucket", "SQS": "Queue", "Kinesis": "Stream", "DynamoDB": "Stream", "SNS": "Topic",
                      "MSK": "Stream", "DocumentDB": "Cluster"}  # fmt: skip
_SAM_POLICIES: Final[dict[str, tuple[str, str, DatasetKind, str]]] = {
    "S3ReadPolicy": ("BucketName", "s3", K.OBJECT_STORE, "read"),
    "S3WritePolicy": ("BucketName", "s3", K.OBJECT_STORE, "write"),
    "S3CrudPolicy": ("BucketName", "s3", K.OBJECT_STORE, "read-write"),
    "S3FullAccessPolicy": ("BucketName", "s3", K.OBJECT_STORE, "read-write"),
    "DynamoDBReadPolicy": ("TableName", "dynamodb", K.TABLE, "read"),
    "DynamoDBWritePolicy": ("TableName", "dynamodb", K.TABLE, "write"),
    "DynamoDBCrudPolicy": ("TableName", "dynamodb", K.TABLE, "read-write"),
    "DynamoDBStreamReadPolicy": ("TableName", "dynamodb", K.TABLE, "read"),
    "SQSPollerPolicy": ("QueueName", "sqs", K.QUEUE, "read"),
    "SQSSendMessagePolicy": ("QueueName", "sqs", K.QUEUE, "write"),
    "SNSPublishMessagePolicy": ("TopicName", "sns", K.STREAM, "write"),
    "SNSCrudPolicy": ("TopicName", "sns", K.STREAM, "read-write"),
    "KinesisStreamReadPolicy": ("StreamName", "kinesis", K.STREAM, "read"),
    "KinesisCrudPolicy": ("StreamName", "kinesis", K.STREAM, "read-write"),
    "FirehoseWritePolicy": ("DeliveryStreamName", "firehose", K.STREAM, "write"),
    "FirehoseCrudPolicy": ("DeliveryStreamName", "firehose", K.STREAM, "read-write"),
}
_READ_VERBS: Final = ("Get", "List", "Describe", "Query", "Scan", "Receive", "Select", "Read", "Subscribe",
                      "BatchGet", "Search", "Consume")  # fmt: skip
_WRITE_VERBS: Final = ("Put", "Write", "Update", "Delete", "Send", "Publish", "Create", "BatchWrite", "Insert",
                       "Upload", "Restore", "Copy")  # fmt: skip


class CloudFormationInterpreter(Interpreter):
    name = "cloudformation"

    def matches(self, document: Mapping[str, Any], file: SourceFile) -> bool:
        if "AWSTemplateFormatVersion" in document:
            return True
        resources = document.get("Resources")
        return isinstance(resources, Mapping) and any(
            isinstance(r, Mapping) and text(r.get("Type")).startswith(("AWS::", "Custom::")) for r in resources.values()
        )

    def interpret(self, document: Mapping[str, Any], findings: Findings) -> Iterable[Part]:
        return _Template(intrinsics(document), findings).run()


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


def _intrinsic(node: object) -> tuple[str, Any] | None:
    if isinstance(node, Mapping) and len(node) == 1:
        key, argument = next(iter(node.items()))
        if key == "Ref" or str(key).startswith("Fn::"):
            return str(key), argument
    return None


class _Template:
    def __init__(self, document: Mapping[str, Any], findings: Findings) -> None:
        self.document = document
        self.findings = findings
        self.resolver = findings.context.resolver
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

    # ------------------------------------------------------------- driver
    def run(self) -> list[Part]:
        """Interpret every resource; resources without a handler are left, rendered, for generic analysis."""
        parts = [Part({key: self.document[key] for key in ("Parameters", "Mappings") if key in self.document})]
        for lid, resource in self.resources.items():
            kind = text(resource.get("Type"))
            handler = _HANDLERS.get(kind)
            if kind not in _STORES and handler is None:
                parts.append(Part({"Resources": {lid: self.rendered(resource)}}, unit=lid))
                continue
            with self.findings.unit(lid):
                if kind in _STORES:
                    self._store(lid)
                if handler is not None:
                    handler(self, lid, self.properties(lid))
        return parts

    # ------------------------------------------------------- evaluation
    def properties(self, lid: str) -> Mapping[str, Any]:
        properties = self.resources.get(lid, {}).get("Properties")
        return properties if isinstance(properties, Mapping) else {}

    def kind(self, lid: str) -> str:
        return text(self.resources.get(lid, {}).get("Type"))

    def value(self, node: object) -> str:
        """Render a property value as text."""
        intrinsic = _intrinsic(node)
        if intrinsic is None:
            return text(node)
        function, argument = intrinsic
        match function:
            case "Ref":
                return self._ref(text(argument))
            case "Fn::GetAtt":
                lid, attribute = _get_att(argument)
                if lid in self.resources and self.kind(lid) in _STORES:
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
        if target in _PSEUDO:
            return _PSEUDO[target]
        if target in self.parameters:
            return text(self.parameters[target]) or f"{{{target}}}"
        if target in self.resources:
            return self.name(target) if self.kind(target) in _STORES else target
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

        return _SUB.sub(substitute, text(template)).replace("${!", "${")

    def name(self, lid: str) -> str:
        """Physical name of a data store; the logical id when CloudFormation generates it."""
        if lid in self._names:
            return self._names[lid]
        if lid in self._resolving:
            return lid
        self._resolving.add(lid)
        store = _STORES[self.kind(lid)]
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

    def function(self, node: object) -> str | None:
        """Name of the Lambda function a value refers to (``!Ref Fn``, ``!GetAtt Fn.Arn``, a name, an ARN)."""
        intrinsic = _intrinsic(node)
        if intrinsic is not None and intrinsic[0] in {"Ref", "Fn::GetAtt"}:
            lid = text(intrinsic[1]) if intrinsic[0] == "Ref" else _get_att(intrinsic[1])[0]
            if self.kind(lid) in _FUNCTIONS:
                return self.value(self.properties(lid).get("FunctionName")) or lid
        rendered = self.value(node)
        return rendered.rsplit(":function:", 1)[-1] or None

    def resource_dataset(self, lid: str) -> Dataset | None:
        store = _STORES.get(self.kind(lid))
        if store is None:
            return None
        system = store.system
        if system.startswith("{"):
            engine = self.value(self.properties(lid).get(system.strip("{}")))
            system = engine_system(engine) if engine else "database"
        return cloud_dataset(system, self.name(lid), store.kind)

    def referenced(self, node: object) -> str | None:
        """Logical id of the data store a value refers to (``!Ref``, ``!GetAtt``, a ``!Sub`` naming one store)."""
        intrinsic = _intrinsic(node)
        if intrinsic is None:
            return None
        function, argument = intrinsic
        if function == "Ref":
            lid = text(argument)
        elif function == "Fn::GetAtt":
            lid = _get_att(argument)[0]
        else:
            ids = {lid for lid in self._mentions(node) if self.kind(lid) in _STORES}
            return ids.pop() if len(ids) == 1 else None
        return lid if lid in self.resources else None

    def _mentions(self, node: object) -> Iterator[str]:
        intrinsic = _intrinsic(node)
        if intrinsic is not None:
            function, argument = intrinsic
            if function == "Ref":
                yield text(argument)
            elif function == "Fn::GetAtt":
                yield _get_att(argument)[0]
            elif function == "Fn::Sub":
                template = argument[0] if isinstance(argument, list) and argument else argument
                yield from (m.split(".", 1)[0] for m in _SUB.findall(text(template)))
            else:
                yield from self._mentions(argument)
        elif isinstance(node, list):
            for item in node:
                yield from self._mentions(item)

    def dataset(self, node: object) -> Dataset | None:
        """The data store a property value points at: a store resource, an ARN, a URI, a queue URL."""
        intrinsic = _intrinsic(node)
        if intrinsic is not None and intrinsic[0] in {"Ref", "Fn::GetAtt"}:
            lid = self.referenced(node)
            return self.resource_dataset(lid) if lid is not None else None
        rendered = self.value(node)
        found = self.resolver.from_uri(rendered) if rendered else None
        if found is not None:
            return found
        lid = self.referenced(node)
        return self.resource_dataset(lid) if lid is not None else None

    def rendered(self, node: object) -> Any:
        """``node`` with every intrinsic function replaced by its rendered value (for generic analysis)."""
        if _intrinsic(node) is not None:
            return self.value(node)
        if isinstance(node, Mapping):
            return {key: self.rendered(value) for key, value in node.items()}
        if isinstance(node, list):
            return [self.rendered(item) for item in node]
        return node

    # ------------------------------------------------------------ output
    def attributes(self, lid: str, **extra: str | None) -> dict[str, str | None]:
        return {"logical_id": lid, "type": self.kind(lid), **extra}

    def declare(self, lid: str, dataset: Dataset, mode: AccessMode, detector: str, **extra: str | None) -> None:
        confidence = Confidence.MEDIUM if detector == "cloudformation.iam" else Confidence.HIGH
        self.findings.access(
            dataset, mode, self.findings.key_line(lid), detector=detector, confidence=confidence,
            snippet=f"{lid}: {self.kind(lid)}", attributes=self.attributes(lid, **extra),
        )  # fmt: skip

    def move(
        self, lid: str, source: Dataset | None, target: Dataset | None, detector: str,
        confidence: float = Confidence.HIGH,
    ) -> None:  # fmt: skip
        if source is not None and target is not None:
            self.findings.transfer(
                source, target, self.findings.key_line(lid), detector=detector, confidence=confidence,
                snippet=f"{lid}: {self.kind(lid)}", attributes=self.attributes(lid),
            )  # fmt: skip

    def _store(self, lid: str) -> None:
        dataset = self.resource_dataset(lid)
        if dataset is not None:
            generated = "true" if self.name(lid) == lid else None
            self.declare(lid, dataset, AccessMode.REFERENCE, "cloudformation.resource", generated_name=generated)


def _get_att(argument: object) -> tuple[str, str]:
    if isinstance(argument, list) and argument:
        return text(argument[0]), text(argument[1]) if len(argument) > 1 else ""
    lid, _, attribute = text(argument).partition(".")
    return lid, attribute


# ----------------------------------------------------------------- handlers
_Handler = Callable[[_Template, str, Mapping[str, Any]], None]


def _firehose(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    stream = template.resource_dataset(lid)
    detector = "cloudformation.firehose"
    template.move(lid, template.dataset(lookup(properties, "KinesisStreamSourceConfiguration.KinesisStreamARN")),
                  stream, detector)  # fmt: skip
    topic = template.value(lookup(properties, "MSKSourceConfiguration.TopicName"))
    template.move(lid, Dataset("kafka", topic, K.STREAM) if topic else None, stream, detector)
    for key in ("S3DestinationConfiguration", "ExtendedS3DestinationConfiguration"):
        config = properties.get(key)
        if isinstance(config, Mapping):
            bucket = template.dataset(config.get("BucketARN"))
            prefix = re.split(r"[!$]?\{", template.value(config.get("Prefix")), maxsplit=1)[0].strip("/")
            if bucket is not None and prefix and bucket.kind is K.OBJECT_STORE:
                bucket = Dataset(bucket.namespace, prefix, bucket.kind)
            template.move(lid, stream, bucket, detector)
    redshift = lookup(properties, "RedshiftDestinationConfiguration.CopyCommand.DataTableName")
    if redshift:
        template.move(lid, stream, template.resolver.table(template.value(redshift), "redshift"), detector)
    snowflake = properties.get("SnowflakeDestinationConfiguration")
    if isinstance(snowflake, Mapping):
        parts = [template.value(snowflake.get(k)) for k in ("Database", "Schema", "Table")]
        template.move(lid, stream, template.resolver.table(".".join(p for p in parts if p), "snowflake"), detector)
    for key in ("AmazonopensearchserviceDestinationConfiguration", "ElasticsearchDestinationConfiguration"):
        domain = lookup(properties, f"{key}.DomainARN")
        template.move(lid, stream, template.dataset(domain) if domain else None, detector)
    url = template.value(lookup(properties, "HttpEndpointDestinationConfiguration.EndpointConfiguration.Url"))
    template.move(lid, stream, template.resolver.from_uri(url) if url else None, detector)
    tables = lookup(properties, "IcebergDestinationConfiguration.DestinationTableConfigurationList")
    for table in mappings(tables):
        database, name = template.value(table.get("DestinationDatabaseName")), template.value(
            table.get("DestinationTableName"))  # fmt: skip
        template.move(lid, stream, Dataset("glue", f"{database}.{name}", K.TABLE) if database and name else None,
                      detector)  # fmt: skip


def _event_source_mapping(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    function = template.function(properties.get("FunctionName"))
    sources = [template.dataset(properties.get("EventSourceArn"))]
    sources += [Dataset("kafka", t, K.STREAM) for t in split_list(properties.get("Topics"))]
    for dataset in (d for d in sources if d is not None):
        template.declare(lid, dataset, AccessMode.READ, "cloudformation.event_source", function=function)


def _function(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    function = template.value(properties.get("FunctionName")) or lid
    variables = lookup(properties, "Environment.Variables")
    for variable, value in variables.items() if isinstance(variables, Mapping) and not _intrinsic(variables) else ():
        dataset = template.dataset(value)
        if dataset is not None:
            template.declare(lid, dataset, AccessMode.REFERENCE, "cloudformation.environment",
                             function=function, variable=str(variable))  # fmt: skip
    events = properties.get("Events")
    for event in events.values() if isinstance(events, Mapping) else ():
        if not isinstance(event, Mapping):
            continue
        found = event.get("Properties")
        event_properties: Mapping[str, Any] = found if isinstance(found, Mapping) else {}
        key = _SAM_EVENTS.get(text(event.get("Type")))
        sources = [template.dataset(event_properties.get(key))] if key else []
        sources += [Dataset("kafka", t, K.STREAM) for t in split_list(event_properties.get("Topics"))]
        for dataset in (d for d in sources if d is not None):
            template.declare(lid, dataset, AccessMode.READ, "cloudformation.event_source", function=function)
    for policy in _as_list(properties.get("Policies")):
        for name, argument in policy.items() if isinstance(policy, Mapping) else ():
            spec = _SAM_POLICIES.get(str(name))
            if spec is None:
                if name == "Statement":
                    _statements(template, lid, {"Statement": argument}, function)
                continue
            key, system, kind, permission = spec
            node = argument.get(key) if isinstance(argument, Mapping) else None
            dataset = template.dataset(node) if template.referenced(node) else None
            if dataset is None and template.value(node):
                dataset = cloud_dataset(system, template.value(node), kind)
            if dataset is not None:
                template.declare(lid, dataset, AccessMode.REFERENCE, "cloudformation.iam",
                                 permission=permission, principal=function)  # fmt: skip


def _permission(actions: list[str]) -> str | None:
    reads = writes = False
    for action in actions:
        operation = action.partition(":")[2]
        if action == "*" or operation in {"", "*"}:
            reads = writes = True
        reads = reads or operation.startswith(_READ_VERBS)
        writes = writes or operation.startswith(_WRITE_VERBS)
    return "read-write" if reads and writes else "read" if reads else "write" if writes else None


def _statements(template: _Template, lid: str, document: object, principal: str) -> None:
    for statement in mappings(lookup(document, "Statement")):
        if text(statement.get("Effect")) != "Allow":
            continue
        actions = [template.value(a) for a in _as_list(statement.get("Action"))]
        permission = _permission(actions)
        for node in _as_list(statement.get("Resource")) if permission else ():
            dataset = template.dataset(node)
            if dataset is not None:
                template.declare(lid, dataset, AccessMode.REFERENCE, "cloudformation.iam",
                                 permission=permission, principal=principal)  # fmt: skip


def _as_list(node: object) -> list[Any]:
    return node if isinstance(node, list) else [node] if node is not None else []


def _role(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    users = [f for f, r in template.resources.items() if r.get("Type") in _FUNCTIONS
             and template.referenced(lookup(r, "Properties.Role")) == lid]  # fmt: skip
    principal = ", ".join(users) or lid
    for policy in mappings(properties.get("Policies")):
        _statements(template, lid, policy.get("PolicyDocument"), principal)


def _policy(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    roles = [template.value(r) for r in _as_list(properties.get("Roles"))]
    _statements(template, lid, properties.get("PolicyDocument"), ", ".join(r for r in roles if r) or lid)


def _subscription(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    topic = template.dataset(properties.get("TopicArn"))
    endpoint = template.dataset(properties.get("Endpoint"))
    if endpoint is not None:
        template.move(lid, topic, endpoint, "cloudformation.subscription")
    elif topic is not None and text(properties.get("Protocol")) == "lambda":
        function = template.function(properties.get("Endpoint"))
        template.declare(lid, topic, AccessMode.READ, "cloudformation.subscription", function=function)


def _topic(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    for subscription in mappings(properties.get("Subscription")):
        template.move(lid, template.resource_dataset(lid), template.dataset(subscription.get("Endpoint")),
                      "cloudformation.subscription")  # fmt: skip


def _bucket(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    bucket = template.resource_dataset(lid)
    notifications = properties.get("NotificationConfiguration")
    if not isinstance(notifications, Mapping):
        return
    for key, target in (("QueueConfigurations", "Queue"), ("TopicConfigurations", "Topic")):
        for config in mappings(notifications.get(key)):
            template.move(lid, bucket, template.dataset(config.get(target)), "cloudformation.s3_notification",
                          Confidence.MEDIUM)  # fmt: skip
    for config in mappings(notifications.get("LambdaConfigurations")):
        if bucket is not None:
            function = template.function(config.get("Function"))
            template.declare(lid, bucket, AccessMode.READ, "cloudformation.s3_notification", function=function)
    if text(lookup(notifications, "EventBridgeConfiguration.EventBridgeEnabled")) == "true":
        template.move(lid, bucket, Dataset("eventbridge", "default", K.STREAM), "cloudformation.s3_notification",
                      Confidence.MEDIUM)  # fmt: skip


def _rule(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    pattern = properties.get("EventPattern")
    if not isinstance(pattern, Mapping):
        return  # schedules trigger work, they carry no data
    buckets = [cloud_dataset("s3", template.value(b), K.OBJECT_STORE)
               for b in _as_list(lookup(pattern, "detail.bucket.name")) if template.value(b)]  # fmt: skip
    bus = properties.get("EventBusName")
    sources = buckets or [template.dataset(bus) or Dataset("eventbridge", template.value(bus) or "default", K.STREAM)]
    for target in mappings(properties.get("Targets")):
        for source in sources:
            template.move(lid, source, template.dataset(target.get("Arn")), "cloudformation.event_rule",
                          Confidence.MEDIUM)  # fmt: skip


def _pipe(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    template.move(lid, template.dataset(properties.get("Source")), template.dataset(properties.get("Target")),
                  "cloudformation.pipe")  # fmt: skip


def _crawler(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    name = template.value(properties.get("DatabaseName"))
    database = Dataset("glue", name, K.DATABASE) if name else None
    found = properties.get("Targets")
    targets: Mapping[str, Any] = found if isinstance(found, Mapping) else {}
    sources = [template.dataset(t.get("Path")) for t in mappings(targets.get("S3Targets"))]
    sources += [Dataset("dynamodb", template.value(t.get("Path")), K.TABLE)
                for t in mappings(targets.get("DynamoDBTargets")) if template.value(t.get("Path"))]  # fmt: skip
    for delta in mappings(targets.get("DeltaTargets")):
        sources += [template.dataset(path) for path in _as_list(delta.get("DeltaTables"))]
    for source in sources:
        template.move(lid, source, database, "cloudformation.glue_crawler")


def _glue_table(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    location = template.dataset(lookup(properties, "TableInput.StorageDescriptor.Location"))
    template.move(lid, location, template.resource_dataset(lid), "cloudformation.glue_table")


def _named_query(template: _Template, lid: str, properties: Mapping[str, Any]) -> None:
    sql = template.value(properties.get("QueryString"))
    if sql:
        line = template.findings.line(sql.splitlines()[0])  # Athena tables live in the Glue catalog
        template.findings.sql(sql, line, detector="cloudformation.athena", system="glue")


_HANDLERS: Final[dict[str, _Handler]] = {
    "AWS::KinesisFirehose::DeliveryStream": _firehose,
    "AWS::Lambda::EventSourceMapping": _event_source_mapping,
    "AWS::Lambda::Function": _function,
    "AWS::Serverless::Function": _function,
    "AWS::IAM::Role": _role,
    "AWS::IAM::Policy": _policy,
    "AWS::IAM::ManagedPolicy": _policy,
    "AWS::SNS::Subscription": _subscription,
    "AWS::SNS::Topic": _topic,
    "AWS::S3::Bucket": _bucket,
    "AWS::Events::Rule": _rule,
    "AWS::Pipes::Pipe": _pipe,
    "AWS::Glue::Crawler": _crawler,
    "AWS::Glue::Table": _glue_table,
    "AWS::Athena::NamedQuery": _named_query,
}
