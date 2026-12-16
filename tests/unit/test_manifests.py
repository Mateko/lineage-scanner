"""Document interpreters: CloudFormation / SAM, Kubernetes custom resources, Kafka Connect, cloud naming."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.cloud import cloud_dataset, engine_system, from_arn, from_sqs_url
from lineage_scanner.domain.models import UNIT_ATTRIBUTE, AccessMode, Confidence, Dataset, DatasetKind
from lineage_scanner.domain.naming import DatasetResolver, known_scheme
from lineage_scanner.pipeline.scanner import Scanner
from tests.conftest import ExtractFile, flows, ids


def _attributes(result, dataset_id: str, mode: str | None = None) -> list[dict[str, str]]:  # type: ignore[no-untyped-def]
    return [dict(a.attributes) for a in result.accesses
            if a.dataset.id == dataset_id and (mode is None or a.mode.value == mode)]  # fmt: skip


# ------------------------------------------------------------- cloud naming
@pytest.mark.parametrize(
    ("arn", "expected"),
    [
        ("arn:aws:s3:::quant-raw", "s3://quant-raw/"),
        ("arn:aws:s3:::quant-raw/ticks/*", "s3://quant-raw/ticks"),
        ("arn:aws:sqs:eu-west-1:123456789012:orders", "sqs://orders"),
        ("arn:aws:sns:eu-west-1:123456789012:alerts:6b0e71bd-7e97", "sns://alerts"),
        ("arn:aws:dynamodb:eu-west-1:1:table/positions/stream/2024-01-01T00:00:00.000", "dynamodb://positions"),
        ("arn:aws:kinesis:eu-west-1:1:stream/ticks", "kinesis://ticks"),
        ("arn:aws:firehose:eu-west-1:1:deliverystream/ticks-to-lake", "firehose://ticks-to-lake"),
        ("arn:aws:kafka:eu-west-1:1:topic/prod/0b9e-11/fills", "kafka://fills"),
        ("arn:aws:glue:eu-west-1:1:table/market/ticks", "glue://market.ticks"),
        ("arn:aws:glue:eu-west-1:1:database/market", "glue://market"),
        ("arn:aws:events:eu-west-1:1:event-bus/trading", "eventbridge://trading"),
        ("arn:aws:timestream:eu-west-1:1:database/md/table/quotes", "timestream://md.quotes"),
        ("arn:aws:rds:eu-west-1:1:cluster:oms", "rds://oms"),
        ("arn:aws-cn:s3:::cn-bucket", "s3://cn-bucket/"),
    ],
)
def test_arns_name_the_same_datasets_as_infrastructure(arn: str, expected: str) -> None:
    dataset = from_arn(arn)
    assert dataset is not None and dataset.id == expected
    assert known_scheme(arn) == "arn"


@pytest.mark.parametrize(
    "arn",
    ["arn:aws:lambda:eu-west-1:1:function:loader", "arn:aws:iam::1:role/x", "arn:aws:s3:::*",
     "arn:aws:s3:eu-west-1:1:accesspoint/ap", "arn:aws:sqs:eu-west-1:1:*", "not-an-arn"],
)  # fmt: skip
def test_non_data_arns_are_ignored(arn: str) -> None:
    assert from_arn(arn) is None


def test_queue_urls_engines_and_buckets() -> None:
    assert from_sqs_url("https://sqs.eu-west-1.amazonaws.com/123456789012/orders") == Dataset(
        "sqs", "orders", DatasetKind.QUEUE
    )
    assert from_sqs_url("https://example.com/123/orders") is None
    resolver = DatasetResolver()
    assert resolver.resolve("https://sqs.us-east-1.amazonaws.com/1/fills") == Dataset("sqs", "fills", DatasetKind.QUEUE)
    assert resolver.resolve("arn:aws:sns:us-east-1:1:alerts") == Dataset("sns", "alerts", DatasetKind.STREAM)
    assert engine_system("aurora-postgresql") == "postgres"
    assert engine_system("custom-engine") == "custom"
    assert cloud_dataset("gs", "bucket/key/x", DatasetKind.OBJECT_STORE).id == "gs://bucket/key/x"


# ----------------------------------------------------------- CloudFormation
TEMPLATE = """
AWSTemplateFormatVersion: "2010-09-09"
Transform: AWS::Serverless-2016-10-31
Parameters:
  Env: {Type: String, Default: prod}
  Prefix: {Type: String}
Mappings:
  Regions: {eu-west-1: {Bucket: eu-archive}}
Resources:
  RawBucket:
    Type: AWS::S3::Bucket
    Properties:
      BucketName: !Sub "quant-raw-${Env}"
      NotificationConfiguration:
        QueueConfigurations:
          - {Event: "s3:ObjectCreated:*", Queue: !GetAtt IngestQueue.Arn}
        LambdaConfigurations:
          - {Event: "s3:ObjectCreated:*", Function: !GetAtt Loader.Arn}
  IngestQueue:
    Type: AWS::SQS::Queue
    Properties: {QueueName: !Join ["-", [!Ref Env, ingest]]}
  Unnamed:
    Type: AWS::SQS::Queue
  TicksStream:
    Type: AWS::Kinesis::Stream
    Properties: {Name: ticks}
  TicksToLake:
    Type: AWS::KinesisFirehose::DeliveryStream
    Properties:
      DeliveryStreamName: ticks-to-lake
      KinesisStreamSourceConfiguration: {KinesisStreamARN: !GetAtt TicksStream.Arn}
      ExtendedS3DestinationConfiguration:
        BucketARN: !GetAtt RawBucket.Arn
        Prefix: "ticks/!{timestamp:yyyy}/"
  ToSnowflake:
    Type: AWS::KinesisFirehose::DeliveryStream
    Properties:
      MSKSourceConfiguration: {TopicName: fills}
      SnowflakeDestinationConfiguration: {Database: RISK, Schema: RAW, Table: FILLS}
  Positions:
    Type: AWS::DynamoDB::Table
    Properties: {TableName: positions}
  Orders:
    Type: AWS::RDS::DBInstance
    Properties: {Engine: aurora-postgresql, DBInstanceIdentifier: oms}
  Market:
    Type: AWS::Glue::Database
    Properties: {DatabaseInput: {Name: market}}
  TicksTable:
    Type: AWS::Glue::Table
    Properties:
      DatabaseName: !Ref Market
      TableInput:
        Name: ticks
        StorageDescriptor: {Location: !Sub "s3://${RawBucket}/ticks/"}
  Crawler:
    Type: AWS::Glue::Crawler
    Properties:
      DatabaseName: !Ref Market
      Targets:
        S3Targets: [{Path: "s3://vendor-drop/eod/"}]
        DynamoDBTargets: [{Path: positions}]
  Loader:
    Type: AWS::Serverless::Function
    Properties:
      Role: !GetAtt LoaderRole.Arn
      Environment:
        Variables:
          POSITIONS: !Ref Positions
          ARCHIVE: !Sub
            - "s3://${Name}/eod/"
            - Name: !FindInMap [Regions, eu-west-1, Bucket]
          IMPORTED: !ImportValue shared-bucket
      Events:
        Files: {Type: SQS, Properties: {Queue: !GetAtt IngestQueue.Arn}}
        Fills: {Type: MSK, Properties: {Stream: !GetAtt Cluster.Arn, Topics: [fills]}}
        Nightly: {Type: Schedule, Properties: {Schedule: "rate(1 day)"}}
      Policies:
        - S3ReadPolicy: {BucketName: !Ref RawBucket}
        - SQSSendMessagePolicy: {QueueName: dead-letters}
        - Statement:
            - {Effect: Allow, Action: ["dynamodb:PutItem"], Resource: !GetAtt Positions.Arn}
  LoaderRole:
    Type: AWS::IAM::Role
    Properties:
      Policies:
        - PolicyDocument:
            Statement:
              - Effect: Allow
                Action: ["s3:GetObject", "s3:ListBucket"]
                Resource: [!Sub "arn:aws:s3:::${RawBucket}/ticks/*", "*"]
              - {Effect: Allow, Action: "kms:Decrypt", Resource: !GetAtt Positions.Arn}
              - {Effect: Deny, Action: "s3:*", Resource: "arn:aws:s3:::secrets"}
  Cluster:
    Type: AWS::MSK::Cluster
    Properties: {ClusterName: prod}
  Alerts:
    Type: AWS::SNS::Topic
    Properties:
      TopicName: alerts
      Subscription: [{Protocol: https, Endpoint: "https://hooks.example.com/alerts"}]
  AlertsToQueue:
    Type: AWS::SNS::Subscription
    Properties: {Protocol: sqs, TopicArn: !Ref Alerts, Endpoint: !GetAtt IngestQueue.Arn}
  UploadRule:
    Type: AWS::Events::Rule
    Properties:
      EventPattern: {source: [aws.s3], detail: {bucket: {name: [vendor-drop]}}}
      Targets: [{Id: q, Arn: !GetAtt IngestQueue.Arn}, {Id: f, Arn: !GetAtt Loader.Arn}]
  Nightly:
    Type: AWS::Events::Rule
    Properties: {ScheduleExpression: "cron(0 2 * * ? *)", Targets: [{Id: q, Arn: !GetAtt IngestQueue.Arn}]}
  Pipe:
    Type: AWS::Pipes::Pipe
    Properties: {Source: !GetAtt Positions.StreamArn, Target: !GetAtt TicksStream.Arn}
  Daily:
    Type: AWS::Athena::NamedQuery
    Properties: {QueryString: "INSERT INTO market.daily SELECT sym FROM market.ticks"}
  EnrichJob:
    Type: AWS::Glue::Job
    Properties:
      DefaultArguments:
        "--input_path": !Sub "s3://${RawBucket}/ticks/"
        "--output_path": s3://quant-curated/ticks/
Outputs:
  BucketName: {Value: !Ref RawBucket}
"""


def test_cloudformation_resources_and_intrinsics(extract_file: ExtractFile) -> None:
    result = extract_file("stack/template.yaml", TEMPLATE)
    declared = ids(result, "reference")
    assert {"s3://quant-raw-prod/", "sqs://prod-ingest", "kinesis://ticks", "firehose://ticks-to-lake",
            "dynamodb://positions", "postgres://oms", "glue://market", "glue://market.ticks", "kafka://prod",
            "sns://alerts", "sqs://Unnamed"} <= declared  # fmt: skip
    assert _attributes(result, "sqs://Unnamed")[0]["generated_name"] == "true"
    (bucket,) = [a for a in result.accesses if a.detector == "cloudformation.resource" and a.dataset.name == "/"
                 and a.dataset.namespace == "s3://quant-raw-prod"]  # fmt: skip
    assert bucket.location.line == 10 and bucket.attributes["logical_id"] == "RawBucket"
    assert bucket.attributes[UNIT_ATTRIBUTE] == "RawBucket"
    environment = {a.attributes["variable"]: a.dataset.id for a in result.accesses
                   if a.detector == "cloudformation.environment"}  # fmt: skip
    assert environment == {"POSITIONS": "dynamodb://positions", "ARCHIVE": "s3://eu-archive/eod"}


def test_cloudformation_pipes_become_flows(extract_file: ExtractFile) -> None:
    result = extract_file("stack/template.yaml", TEMPLATE)
    assert {
        ("s3://quant-raw-prod/", "sqs://prod-ingest"),  # S3 notification
        ("kinesis://ticks", "firehose://ticks-to-lake"),
        ("firehose://ticks-to-lake", "s3://quant-raw-prod/ticks"),  # static part of the prefix
        ("kafka://fills", "firehose://ToSnowflake"),
        ("firehose://ToSnowflake", "snowflake://risk.raw.fills"),  # unquoted identifiers are case-insensitive
        ("s3://quant-raw-prod/ticks", "glue://market.ticks"),  # a Glue table reads its location
        ("s3://vendor-drop/eod", "glue://market"),
        ("dynamodb://positions", "glue://market"),
        ("sns://alerts", "sqs://prod-ingest"),
        ("sns://alerts", "https://hooks.example.com/alerts"),
        ("s3://vendor-drop/", "sqs://prod-ingest"),  # EventBridge rule on the bucket's events
        ("dynamodb://positions", "kinesis://ticks"),  # EventBridge Pipe from the table's stream
        ("glue://market.ticks", "glue://market.daily"),  # Athena SQL resolves in the Glue catalog
    } <= flows(result)
    assert not {f for f in flows(result) if f[0] == "eventbridge://default"}  # schedules carry no data
    notification = next(f for f in result.flows if f.detector == "cloudformation.s3_notification")
    assert notification.confidence == Confidence.MEDIUM


def test_cloudformation_functions_permissions_and_generic_remainder(extract_file: ExtractFile) -> None:
    result = extract_file("stack/template.yaml", TEMPLATE)
    reads = {(a.dataset.id, a.attributes.get("function")) for a in result.accesses if a.mode is AccessMode.READ
             and a.detector in {"cloudformation.event_source", "cloudformation.s3_notification"}}  # fmt: skip
    assert {("sqs://prod-ingest", "Loader"), ("kafka://fills", "Loader"), ("kafka://prod", "Loader"),
            ("s3://quant-raw-prod/", "Loader")} <= reads  # fmt: skip
    grants = {(a.dataset.id, a.attributes["permission"], a.attributes["principal"])
              for a in result.accesses if a.detector == "cloudformation.iam"}  # fmt: skip
    assert grants == {
        ("s3://quant-raw-prod/", "read", "Loader"),
        ("sqs://dead-letters", "write", "Loader"),
        ("dynamodb://positions", "write", "Loader"),
        ("s3://quant-raw-prod/ticks", "read", "Loader"),  # role policy, attributed to the function using it
    }
    assert all(a.mode is AccessMode.REFERENCE for a in result.accesses if a.detector == "cloudformation.iam")
    # resources without an interpreter go through generic analysis, rendered and kept apart
    job = [a for a in result.accesses if a.attributes.get(UNIT_ATTRIBUTE) == "EnrichJob"]
    assert {(a.dataset.id, a.mode) for a in job} == {
        ("s3://quant-raw-prod/ticks", AccessMode.READ),
        ("s3://quant-curated/ticks", AccessMode.WRITE),
    }
    assert not any("Outputs" in a.attributes.get("key", "") for a in result.accesses)


def test_cloudformation_json_templates(extract_file: ExtractFile) -> None:
    template = {
        "Resources": {
            "Topic": {"Type": "AWS::SNS::Topic", "Properties": {"TopicName": "fills"}},
            "Queue": {"Type": "AWS::SQS::Queue"},
            "Sub": {"Type": "AWS::SNS::Subscription", "Properties": {
                "TopicArn": {"Ref": "Topic"}, "Protocol": "sqs", "Endpoint": {"Fn::GetAtt": ["Queue", "Arn"]}}},
            "Fn": {"Type": "AWS::Lambda::EventSourceMapping", "Properties": {
                "FunctionName": "loader", "EventSourceArn": {"Fn::Sub": "arn:aws:sqs:${AWS::Region}:1:Queue"}}},
        }
    }  # fmt: skip
    result = extract_file("cdk.out/Stack.template.json", json.dumps(template, indent=1))
    assert ("sns://fills", "sqs://Queue") in flows(result)
    assert _attributes(result, "sqs://Queue", "read")[-1]["function"] == "loader"


def test_cloudformation_units_keep_resources_apart_in_co_occurrence(tmp_path: Path) -> None:
    (tmp_path / "template.yaml").write_text(TEMPLATE, encoding="utf-8")
    graph = Scanner(ScanConfig(load_plugins=False)).scan(tmp_path).graph
    inferred = {(f.source.id, f.target.id) for f in graph.flows if f.detector.startswith("infer")}
    assert inferred == {("s3://quant-raw-prod/ticks", "s3://quant-curated/ticks")}  # the Glue job's own arguments


def test_yaml_tags_outside_cloudformation_still_read_as_values(extract_file: ExtractFile) -> None:
    result = extract_file("deploy/vars.yml", "warehouse:\n  table: !unsafe raw.trades\n  password: !vault |\n    x\n")
    assert "warehouse://raw.trades" in ids(result)


# --------------------------------------------------------------- Kubernetes
K8S = """
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata: {name: trades-topic, labels: {strimzi.io/cluster: prod}}
spec: {topicName: oms.public.trades, partitions: 12}
---
apiVersion: kafka.strimzi.io/v1
kind: KafkaConnector
metadata: {name: oms-cdc}
spec:
  class: io.debezium.connector.postgresql.PostgresConnector
  config:
    database.hostname: oms-db
    database.port: 5432
    database.dbname: oms
    topic.prefix: oms
    table.include.list: public.trades,audit.*
---
apiVersion: bigquery.cnrm.cloud.google.com/v1beta1
kind: BigQueryTable
metadata: {name: fills}
spec: {resourceID: fills_v2, datasetRef: {name: trading}}
---
apiVersion: bigquery.cnrm.cloud.google.com/v1beta1
kind: BigQueryTable
metadata: {name: orphan}
---
apiVersion: pubsub.cnrm.cloud.google.com/v1beta1
kind: PubSubSubscription
metadata: {name: fills-to-bq}
spec:
  topicRef: {external: projects/p/topics/fills}
  bigqueryConfig: {table: "my-proj:trading.fills_v2"}
---
apiVersion: pubsub.cnrm.cloud.google.com/v1beta1
kind: PubSubSubscription
metadata: {name: pull}
spec: {topicRef: {name: quotes}}
---
apiVersion: bigquery.cnrm.cloud.google.com/v1beta1
kind: BigQueryJob
metadata: {name: daily-pnl}
spec:
  query:
    query: "SELECT desk, sum(pnl) AS pnl FROM trading.fills_v2 GROUP BY desk"
    destinationTable: {tableRef: {external: projects/p/datasets/reports/tables/daily_pnl}}
  load:
    sourceUris: ["gs://drop/eod/*.csv"]
    destinationTable: {tableRef: {external: projects/p/datasets/raw/tables/eod}}
---
apiVersion: s3.services.k8s.aws/v1alpha1
kind: Bucket
metadata: {name: lake}
spec: {name: quant-raw-prod}
---
apiVersion: rds.services.k8s.aws/v1alpha1
kind: DBInstance
metadata: {name: oms}
spec: {engine: postgres, dbInstanceIdentifier: oms-prod}
---
apiVersion: lambda.services.k8s.aws/v1alpha1
kind: EventSourceMapping
metadata: {name: loader-trigger}
spec: {functionName: loader, eventSourceARN: "arn:aws:sqs:eu-west-1:1:orders"}
---
apiVersion: s3.aws.upbound.io/v1beta1
kind: Bucket
metadata: {name: curated, annotations: {crossplane.io/external-name: quant-curated}}
---
apiVersion: pipes.aws.upbound.io/v1beta1
kind: Pipe
metadata: {name: orders-to-stream}
spec:
  forProvider: {source: "arn:aws:sqs:eu-west-1:1:orders", target: "arn:aws:kinesis:eu-west-1:1:stream/orders"}
---
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata: {name: oms-db}
spec: {instances: 3}
---
apiVersion: acid.zalan.do/v1
kind: postgresql
metadata: {name: risk-db}
spec: {databases: {risk: risk_owner}}
---
apiVersion: v1
kind: ConfigMap
metadata: {name: settings}
data: {DATABASE_URL: "postgresql://oms-db:5432/oms"}
"""


def test_kubernetes_custom_resources(extract_file: ExtractFile) -> None:
    result = extract_file("k8s/platform.yaml", K8S)
    assert {"kafka://oms.public.trades", "bigquery://trading.fills_v2", "s3://quant-raw-prod/", "postgres://oms-prod",
            "s3://quant-curated/", "postgres://oms-db-rw/app", "postgres://risk-db/risk"} <= ids(result, "reference")  # fmt: skip
    assert _attributes(result, "kafka://oms.public.trades", "reference")[0]["cluster"] == "prod"
    assert not any("orphan" in d for d in ids(result))  # a table without its dataset is not guessed
    assert {
        ("warehouse://public.trades", "kafka://oms.public.trades"),  # Strimzi KafkaConnector -> Kafka Connect
        ("pubsub://fills", "bigquery://trading.fills_v2"),  # BigQuery subscription
        ("bigquery://trading.fills_v2", "bigquery://reports.daily_pnl"),  # BigQueryJob query, in BigQuery
        ("gs://drop/eod/*.csv", "bigquery://raw.eod"),  # BigQueryJob load
        ("sqs://orders", "kinesis://orders"),  # Crossplane EventBridge Pipe
    } <= flows(result)
    assert _attributes(result, "pubsub://quotes", "read")[0]["subscription"] == "pull"
    assert _attributes(result, "sqs://orders", "read")[0]["function"] == "loader"
    assert "postgres://oms-db:5432/oms" in ids(result)  # plain objects keep generic analysis
    units = {a.attributes.get(UNIT_ATTRIBUTE) for a in result.accesses}
    assert {"KafkaTopic/trades-topic", "connector/oms-cdc", "Bucket/curated", None} <= units


# ------------------------------------------------------------ Kafka Connect
def _connector(extract_file: ExtractFile, config: dict[str, str], name: str = "c") -> set[tuple[str, str]]:
    return flows(extract_file(f"connect/{name}.json", json.dumps({"name": name, "config": config})))


def test_debezium_sources_follow_topic_naming(extract_file: ExtractFile) -> None:
    postgres = {"connector.class": "io.debezium.connector.postgresql.PostgresConnector", "topic.prefix": "oms",
                "database.hostname": "db", "table.include.list": r"public.trades,public\.orders,audit.*"}  # fmt: skip
    assert _connector(extract_file, postgres) == {
        ("warehouse://public.trades", "kafka://oms.public.trades"),
        ("warehouse://public.orders", "kafka://oms.public.orders"),
    }
    sqlserver = {"connector.class": "io.debezium.connector.sqlserver.SqlServerConnector", "topic.prefix": "erp",
                 "database.names": "sales", "table.include.list": "dbo.fills"}  # fmt: skip
    assert _connector(extract_file, sqlserver) == {("warehouse://dbo.fills", "kafka://erp.sales.dbo.fills")}
    mongo = {"connector.class": "io.debezium.connector.mongodb.MongoDbConnector", "topic.prefix": "app",
             "collection.include.list": "crm.clients"}  # fmt: skip
    assert _connector(extract_file, mongo) == {("mongodb://crm.clients", "kafka://app.crm.clients")}


def test_routing_transforms_rename_topics(extract_file: ExtractFile) -> None:
    config = {
        "connector.class": "io.debezium.connector.mysql.MySqlConnector", "topic.prefix": "shop",
        "table.include.list": "inventory.orders", "transforms": "unwrap,route",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
        "transforms.route.type": "io.debezium.transforms.ByLogicalTableRouter",
        "transforms.route.topic.regex": r"shop\.inventory\.(.*)", "transforms.route.topic.replacement": "cdc.$1",
    }  # fmt: skip
    result = extract_file("connect/routed.json", json.dumps(config))
    (flow,) = result.flows
    assert (flow.target.id, flow.confidence) == ("kafka://cdc.orders", Confidence.HIGH)
    config |= {"transforms": "outbox", "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter"}
    (flow,) = extract_file("connect/outbox.json", json.dumps(config)).flows
    assert (flow.target.id, flow.confidence) == ("kafka://shop.inventory.orders", Confidence.MEDIUM)


def test_sink_connectors(extract_file: ExtractFile) -> None:
    jdbc = {"connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector", "topics": "oms.public.orders",
            "connection.url": "jdbc:postgresql://dwh:5432/analytics", "table.name.format": "staging.${topic}"}  # fmt: skip
    assert _connector(extract_file, jdbc) == {("kafka://oms.public.orders", "warehouse://staging.oms_public_orders")}
    s3 = {"connector.class": "io.confluent.connect.s3.S3SinkConnector", "topics": "fills, quotes",
          "s3.bucket.name": "lake"}  # fmt: skip
    assert _connector(extract_file, s3) == {("kafka://fills", "s3://lake/topics/fills"),
                                            ("kafka://quotes", "s3://lake/topics/quotes")}  # fmt: skip
    bigquery = {"connector.class": "com.wepay.kafka.connect.bigquery.BigQuerySinkConnector", "topics": "fills,md.quotes",
                "defaultDataset": "trading", "topic2TableMap": "fills:fills_raw"}  # fmt: skip
    assert _connector(extract_file, bigquery) == {("kafka://fills", "bigquery://trading.fills_raw"),
                                                  ("kafka://md.quotes", "bigquery://trading.md_quotes")}  # fmt: skip
    snowflake = {"connector.class": "com.snowflake.kafka.connector.SnowflakeSinkConnector", "topics": "fills",
                 "snowflake.database.name": "RISK", "snowflake.schema.name": "RAW"}  # fmt: skip
    assert _connector(extract_file, snowflake) == {("kafka://fills", "snowflake://risk.raw.fills")}
    elastic = {"connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
               "topics": "Alerts", "connection.url": "https://es:9200"}  # fmt: skip
    assert _connector(extract_file, elastic) == {("kafka://Alerts", "elasticsearch://es:9200/alerts")}
    mongo = {"connector.class": "com.mongodb.kafka.connect.MongoSinkConnector", "topics": "fills",
             "database": "risk", "topic.override.fills.collection": "executions"}  # fmt: skip
    assert _connector(extract_file, mongo) == {("kafka://fills", "mongodb://risk.executions")}
    http = {"connector.class": "io.confluent.connect.http.HttpSinkConnector", "topics": "alerts",
            "http.api.url": "https://hooks.example.com/alerts"}  # fmt: skip
    assert _connector(extract_file, http) == {("kafka://alerts", "https://hooks.example.com/alerts")}
    regex = {
        "connector.class": "io.confluent.connect.s3.S3SinkConnector",
        "topics.regex": "md\\..*",
        "s3.bucket.name": "x",
    }
    assert _connector(extract_file, regex) == set()


def test_source_connectors_and_properties_files(extract_file: ExtractFile) -> None:
    jdbc = {"connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector", "topic.prefix": "pg-",
            "connection.url": "jdbc:postgresql://db/oms", "table.whitelist": "trades,orders"}  # fmt: skip
    assert _connector(extract_file, jdbc) == {("warehouse://trades", "kafka://pg-trades"),
                                              ("warehouse://orders", "kafka://pg-orders")}  # fmt: skip
    query = {"connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector", "topic.prefix": "eod-prices",
             "query": "SELECT p.sym, p.px FROM prices p JOIN instruments i ON i.sym = p.sym"}  # fmt: skip
    assert _connector(extract_file, query) == {("warehouse://prices", "kafka://eod-prices"),
                                               ("warehouse://instruments", "kafka://eod-prices")}  # fmt: skip
    mongo = {"connector.class": "com.mongodb.kafka.connect.MongoSourceConnector", "database": "crm",
             "collection": "clients", "topic.prefix": "app"}  # fmt: skip
    assert _connector(extract_file, mongo) == {("mongodb://crm.clients", "kafka://app.crm.clients")}
    mirror = {"connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
              "source.cluster.alias": "us", "topics": "fills, md\\..*"}  # fmt: skip
    assert _connector(extract_file, mirror) == {("kafka://fills", "kafka://us.fills")}
    properties = "name=local\nconnector.class=FileStreamSource\nfile=/data/fills.csv\ntopic=fills\n"
    assert flows(extract_file("connect/file-source.properties", properties)) == {
        ("file:///data/fills.csv", "kafka://fills")
    }
    sink = (
        "name=dump\nconnector.class=org.apache.kafka.connect.file.FileStreamSinkConnector\ntopics=fills\nfile=out.txt\n"
    )
    assert flows(extract_file("connect/file-sink.properties", sink)) == {("kafka://fills", "file://out.txt")}
    unknown = {
        "connector.class": "com.acme.RedisSinkConnector",
        "topics": "fills",
        "connection.url": "redis://cache:6379",
    }
    result = extract_file("connect/redis.json", json.dumps({"name": "r", "config": unknown}))
    assert {"kafka://fills", "redis://cache:6379"} <= ids(result) and not result.flows
