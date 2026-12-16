"""Step Functions state machines and DMS replications (CloudFormation / SAM, Terraform, ASL files)."""

from __future__ import annotations

import json
from pathlib import Path
from textwrap import dedent
from typing import Any

import pytest

from lineage_scanner.config import ScanConfig
from lineage_scanner.domain.models import ExtractionResult
from lineage_scanner.exporters.base import ExportContext
from lineage_scanner.exporters.openlineage import OpenLineageExporter
from lineage_scanner.extractors.manifests.dms import Endpoint, _rules, _selected, target_name
from lineage_scanner.extractors.manifests.stepfunctions import _Graph
from lineage_scanner.pipeline.scanner import Scanner, ScanResult
from tests.conftest import ExtractFile, flows, ids


def _task(resource: str, parameters: dict[str, Any] | None = None, **fields: Any) -> dict[str, Any]:
    return {"Type": "Task", "Resource": resource, **({"Parameters": parameters} if parameters else {}), **fields}


def _jobs(result: ExtractionResult) -> dict[str, tuple[str, tuple[str, ...]]]:
    return {job.name: (job.parent, job.upstream) for job in result.jobs if job.parent}


def _by_job(result: ExtractionResult) -> set[tuple[str, str, str]]:
    return {(a.job.name, a.mode.value, a.dataset.id) for a in result.accesses}


# ------------------------------------------------------------------ state graph


def test_upstream_jobs_follow_transitions_through_choices_branches_and_maps() -> None:
    graph = _Graph({
        "StartAt": "A",
        "States": {
            "A": _task("arn:aws:states:::lambda:invoke", Next="Pick"),
            "Pick": {"Type": "Choice", "Choices": [{"Next": "Fan"}], "Default": "Skip"},
            "Skip": {"Type": "Pass", "Next": "Done"},
            "Fan": {"Type": "Parallel", "Next": "Done", "Branches": [
                {"StartAt": "B", "States": {"B": _task("arn:aws:states:::sns:publish", Next="C"),
                                            "C": _task("arn:aws:states:::sns:publish", End=True)}},
                {"StartAt": "A", "States": {"A": _task("arn:aws:states:::sns:publish", End=True)}},
            ]},
            "Done": _task("arn:aws:states:::sns:publish", End=True,
                          Catch=[{"ErrorEquals": ["States.ALL"], "Next": "Fail"}]),
            "Fail": {"Type": "Fail"},
        },
    })  # fmt: skip
    assert graph.upstream("B") == ["A"]
    assert graph.upstream("C") == ["B"]
    assert graph.upstream("Fan.A") == ["A"]  # a nested name that collides keeps its parent as prefix
    assert graph.upstream("Done") == ["A", "C", "Fan.A"]  # through Pass and out of both branches
    assert graph.upstream("A") == []


# ------------------------------------------------------------------ integrations


INTEGRATIONS = {
    "StartAt": "Query",
    "States": {
        "Query": {
            "Type": "Task", "QueryLanguage": "JSONata", "Next": "Copy",
            "Resource": "arn:aws:states:::athena:startQueryExecution.sync",
            "Arguments": {"QueryString": "INSERT INTO lake.daily SELECT * FROM lake.fills", "WorkGroup": "wg"},
        },
        "Copy": _task("arn:aws:states:::aws-sdk:s3:copyObject",
                      {"Bucket": "archive", "Key": "fills.csv", "CopySource": "lake/fills.csv"}, Next="Get"),
        "Get": _task("arn:aws:states:::aws-sdk:s3:getObject", {"Bucket": "lake", "Key.$": "$.key"}, Next="Batch"),
        "Batch": _task("arn:aws:states:::aws-sdk:dynamodb:batchWriteItem",
                       {"RequestItems": {"runs": [], "audit": []}}, Next="Tx"),
        "Tx": _task("arn:aws:states:::aws-sdk:dynamodb:transactWriteItems",
                    {"TransactItems": [{"Put": {"TableName": "positions"}}]}, Next="Queue"),
        "Queue": _task("arn:aws:states:::sqs:sendMessage.waitForTaskToken",
                       {"QueueUrl": "https://sqs.eu-west-1.amazonaws.com/1/approvals", "MessageBody.$": "$"},
                       Next="Bus"),
        "Bus": _task("arn:aws:states:::events:putEvents", {"Entries": [{"Source": "x", "EventBusName": "ops"}]},
                     Next="Stream"),
        "Stream": _task("arn:aws:states:::aws-sdk:kinesis:putRecord", {"StreamName": "ticks"}, Next="Hose"),
        "Hose": _task("arn:aws:states:::aws-sdk:firehose:putRecord", {"DeliveryStreamName": "to-lake"},
                      Next="Call"),
        "Call": _task("arn:aws:states:::http:invoke", {"ApiEndpoint": "https://api.vendor.io/v1/prices",
                                                        "Method": "GET"}, Next="Fn"),
        "Fn": _task("arn:aws:lambda:eu-west-1:1:function:enrich", Next="Dynamic"),
        "Dynamic": {"Type": "Task", "QueryLanguage": "JSONata", "End": True,
                    "Resource": "arn:aws:states:::dynamodb:getItem",
                    "Arguments": {"TableName": "{% $states.input.table %}"}},
    },
}  # fmt: skip


def test_service_integrations(extract_file: ExtractFile) -> None:
    result = extract_file("flows/ops.asl.json", json.dumps(INTEGRATIONS, indent=2))
    assert _by_job(result) == {
        ("ops.Query", "read", "glue://lake.fills"),
        ("ops.Query", "write", "glue://lake.daily"),
        ("ops.Copy", "read", "s3://lake/fills.csv"),
        ("ops.Copy", "write", "s3://archive/fills.csv"),
        ("ops.Get", "read", "s3://lake/"),  # the key is known at run time, the bucket is not
        ("ops.Batch", "write", "dynamodb://runs"),
        ("ops.Batch", "write", "dynamodb://audit"),
        ("ops.Tx", "write", "dynamodb://positions"),
        ("ops.Queue", "write", "sqs://approvals"),
        ("ops.Bus", "write", "eventbridge://ops"),
        ("ops.Stream", "write", "kinesis://ticks"),
        ("ops.Hose", "write", "firehose://to-lake"),
        ("ops.Call", "read", "https://api.vendor.io/v1/prices"),
    }  # `Fn` is compute, `Dynamic` is a JSONata expression
    assert ("glue://lake.fills", "glue://lake.daily") in flows(result)
    assert _jobs(result)["ops.Copy"] == ("ops", ("ops.Query",))
    query = next(a for a in result.accesses if a.job.name == "ops.Query")
    assert query.location.line == result.accesses[0].location.line > 1  # the state's key line


def test_map_reader_writer_and_placeholder_templates(extract_file: ExtractFile) -> None:
    result = extract_file("flows/scan.asl.yaml", dedent('''
        StartAt: Scan
        States:
          Scan:
            Type: Map
            ItemReader:
              Resource: arn:aws:states:::s3:listObjectsV2
              Parameters: {Bucket: drop, Prefix: quotes/}
            ResultWriter:
              Resource: arn:aws:states:::s3:putObject
              Parameters: {Bucket: drop, Prefix: results}
            ItemProcessor:
              StartAt: Load
              States:
                Load:
                  Type: Task
                  Resource: arn:aws:states:::aws-sdk:redshiftdata:executeStatement
                  Parameters: {Sql: "INSERT INTO md.quotes SELECT * FROM md.stage", Database: md}
                  End: true
            End: true
    '''))  # fmt: skip
    assert ("scan.Scan", "read", "s3://drop/quotes") in _by_job(result)
    assert ("scan.Scan", "write", "s3://drop/results") in _by_job(result)
    assert ("redshift://md.stage", "redshift://md.quotes") in flows(result)
    assert _jobs(result)["scan.Load"] == ("scan", ("scan.Scan",))
    template = extract_file("flows/tpl.asl.json", json.dumps({"StartAt": "A", "States": {"A": _task(
        "arn:aws:states:::sns:publish", {"TopicArn": "${Topic}"}, End=True)}}))  # fmt: skip
    assert not template.accesses and not _jobs(template)  # analysed where it is deployed


# ------------------------------------------------------------------ deployments


SAM = dedent("""
    Transform: AWS::Serverless-2016-10-31
    Resources:
      Runs:
        Type: AWS::DynamoDB::Table
        Properties: {TableName: eod-runs}
      Eod:
        Type: AWS::Serverless::StateMachine
        Properties:
          Name: eod
          DefinitionUri: statemachine/eod.asl.json
          DefinitionSubstitutions: {RunsTable: !Ref Runs}
      Inline:
        Type: AWS::StepFunctions::StateMachine
        Properties:
          StateMachineName: inline
          Definition:
            StartAt: Put
            States:
              Put:
                Type: Task
                Resource: arn:aws:states:::dynamodb:putItem
                Parameters: {TableName: !Ref Runs}
                End: true
      AsString:
        Type: AWS::StepFunctions::StateMachine
        Properties:
          DefinitionString: !Sub |
            {"StartAt": "Notify", "States": {"Notify": {"Type": "Task", "End": true,
              "Resource": "arn:aws:states:::sns:publish",
              "Parameters": {"TopicArn": "arn:aws:sns:${AWS::Region}:1:done"}}}}
""")
EOD = {"StartAt": "Record", "States": {"Record": _task("arn:aws:states:::dynamodb:putItem",
                                                       {"TableName": "${RunsTable}"}, End=True)}}  # fmt: skip


def _scan(root: Path, files: dict[str, str], **config: Any) -> ScanResult:
    for name, content in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(content)
    return Scanner(ScanConfig(load_plugins=False, workers=1, **config)).scan(root)


def test_cloudformation_and_sam_state_machines(tmp_path: Path) -> None:
    result = _scan(tmp_path, {"template.yaml": SAM, "statemachine/eod.asl.json": json.dumps(EOD)})
    accesses = {(a.job.name, a.mode.value, a.dataset.id) for a in result.graph.accesses if a.job.parent}
    assert accesses == {
        ("eod.Record", "write", "dynamodb://eod-runs"),
        ("inline.Put", "write", "dynamodb://eod-runs"),
        ("AsString.Notify", "write", "sns://done"),
    }
    assert {j.name for j in result.graph.jobs.values() if not j.parent} >= {"eod", "inline", "AsString"}


def test_definition_files_are_traced_by_the_cache(tmp_path: Path) -> None:
    root, cache = tmp_path / "repo", tmp_path / "cache"
    _scan(root, {"template.yaml": SAM, "statemachine/eod.asl.json": json.dumps(EOD)}, cache=True, cache_dir=cache)
    changed = json.loads(json.dumps(EOD).replace("dynamodb:putItem", "dynamodb:getItem"))
    result = _scan(root, {"statemachine/eod.asl.json": json.dumps(changed)}, cache=True, cache_dir=cache)
    assert result.cache is not None and result.cache.extracted == 2  # the definition and the template using it
    assert ("eod.Record", "read", "dynamodb://eod-runs") in {
        (a.job.name, a.mode.value, a.dataset.id) for a in result.graph.accesses
    }


def test_terraform_state_machines(tmp_path: Path) -> None:
    result = _scan(tmp_path, {
        "infra/sfn.tf": dedent('''
            resource "aws_s3_bucket" "lake" { bucket = "quant-lake" }
            resource "aws_sfn_state_machine" "inline" {
              name       = "inline"
              definition = jsonencode({
                StartAt = "Copy"
                States = {
                  Copy = {
                    Type       = "Task"
                    Resource   = "arn:aws:states:::aws-sdk:s3:copyObject"
                    Parameters = { Bucket = aws_s3_bucket.lake.bucket, Key = "b", CopySource = "drop/a" }
                    End        = true
                  }
                }
              })
            }
            resource "aws_sfn_state_machine" "templated" {
              name       = "templated"
              definition = templatefile("${path.module}/sm.asl.json", { topic = "arn:aws:sns:x:1:done" })
            }
        '''),
        "infra/sm.asl.json": json.dumps({"StartAt": "Tell", "States": {"Tell": _task(
            "arn:aws:states:::sns:publish", {"TopicArn": "${topic}"}, End=True)}}),
    })  # fmt: skip
    accesses = {(a.job.name, a.mode.value, a.dataset.id, a.location.line) for a in result.graph.accesses
                if a.job.parent}  # fmt: skip
    assert accesses == {
        ("inline.Copy", "read", "s3://drop/a", 8),  # the state's `Copy = {` line
        ("inline.Copy", "write", "s3://quant-lake/b", 8),
        ("templated.Tell", "write", "sns://done", 17),  # from templatefile(): the resource's line
    }


# ------------------------------------------------------------------ DMS


def test_table_mapping_rules() -> None:
    rules = _rules(json.dumps({"rules": [
        {"rule-type": "selection", "rule-id": "1", "rule-action": "include",
         "object-locator": {"schema-name": "oms", "table-name": "fills"}},
        {"rule-type": "selection", "rule-id": "2", "rule-action": "include",
         "object-locator": {"schema-name": "oms", "table-name": "orders"}},
        {"rule-type": "selection", "rule-id": "3", "rule-action": "exclude",
         "object-locator": {"schema-name": "oms", "table-name": "ord%"}},
        {"rule-type": "selection", "rule-id": "4", "rule-action": "include",
         "object-locator": {"schema-name": "ref", "table-name": "%"}},
        {"rule-type": "transformation", "rule-id": "6", "rule-action": "convert-uppercase", "rule-target": "table",
         "object-locator": {"schema-name": "%", "table-name": "%"}},
        {"rule-type": "transformation", "rule-id": "5", "rule-action": "add-prefix", "rule-target": "table",
         "value": "dms_", "object-locator": {"schema-name": "oms", "table-name": "fills"}},
        {"rule-type": "transformation", "rule-id": "7", "rule-action": "rename", "rule-target": "schema",
         "value": "raw", "object-locator": {"schema-name": "oms"}},
    ]}))  # fmt: skip
    assert _selected(rules) == ([("oms", "fills")], True)
    assert target_name("oms", "fills", rules) == ("raw", "dms_fills")  # rule 5 precedes rule 6
    assert target_name("ref", "fx", rules) == ("ref", "FX")


@pytest.mark.parametrize(
    ("properties", "table"),
    [
        ({"EngineName": "s3", "S3Settings": {"BucketName": "lake", "BucketFolder": "cdc"}}, "s3://lake/cdc/oms/fills"),
        ({"engine_name": "kafka", "kafka_settings": [{"broker": "b:9092"}]}, "kafka://kafka-default-topic"),
        (
            {"EngineName": "kinesis", "KinesisSettings": {"StreamArn": "arn:aws:kinesis:r:1:stream/cdc"}},
            "kinesis://cdc",
        ),
        ({"EngineName": "dynamodb"}, "dynamodb://fills"),
        ({"EngineName": "redshift", "DatabaseName": "dw"}, "redshift://oms.fills"),
        ({"EngineName": "docdb", "DatabaseName": "app"}, "mongodb://oms.fills"),
        ({"EngineName": "aurora-postgresql", "ServerName": "db", "DatabaseName": "oms"}, "warehouse://oms.fills"),
    ],
)
def test_endpoint_tables(properties: dict[str, Any], table: str) -> None:
    from lineage_scanner.domain.naming import DatasetResolver

    dataset = Endpoint.of(properties).table("oms", "fills", DatasetResolver())
    assert dataset is not None and dataset.id == table


def test_cloudformation_replication_and_self_copies(extract_file: ExtractFile) -> None:
    result = extract_file("infra/dms.yaml", dedent('''
        Resources:
          Oms: {Type: AWS::DMS::Endpoint, Properties: {EndpointType: source, EngineName: postgres,
                ServerName: oms.db, Port: 5432, DatabaseName: oms}}
          Replica: {Type: AWS::DMS::Endpoint, Properties: {EndpointType: target, EngineName: aurora-postgresql,
                    ServerName: replica.db, DatabaseName: oms}}
          Lake: {Type: AWS::DMS::Endpoint, Properties: {EndpointType: target, EngineName: s3,
                 S3Settings: {BucketName: quant-lake}}}
          ToLake:
            Type: AWS::DMS::ReplicationTask
            Properties:
              MigrationType: full-load-and-cdc
              SourceEndpointArn: !Ref Oms
              TargetEndpointArn: !Ref Lake
              TableMappings: '{"rules": [{"rule-type": "selection", "rule-id": "1", "rule-action": "include",
                "object-locator": {"schema-name": "public", "table-name": "fills"}}]}'
          Migrate:
            Type: AWS::DMS::ReplicationConfig
            Properties:
              ReplicationType: full-load
              SourceEndpointArn: !Ref Oms
              TargetEndpointArn: !Ref Replica
              TableMappings:
                rules: [{rule-type: selection, rule-id: "1", rule-action: include,
                         object-locator: {schema-name: public, table-name: fills}}]
    '''))  # fmt: skip
    assert flows(result) == {("warehouse://public.fills", "s3://quant-lake/public/fills")}  # the copy onto itself
    assert {"postgres://oms.db:5432/oms", "s3://quant-lake/"} <= ids(result, "reference")
    task = next(a for a in result.accesses if a.dataset.id == "s3://quant-lake/public/fills")
    assert task.attributes.get("migration_type") == "full-load-and-cdc"


def test_terraform_replication(extract_file: ExtractFile) -> None:
    result = extract_file("infra/dms.tf", dedent('''
        resource "aws_dms_endpoint" "oms" {
          endpoint_id   = "oms"
          endpoint_type = "source"
          engine_name   = "mysql"
          server_name   = "oms.db"
          database_name = "oms"
        }
        resource "aws_dms_endpoint" "stream" {
          endpoint_id   = "stream"
          endpoint_type = "target"
          engine_name   = "kafka"
          kafka_settings {
            broker = "kafka:9092"
            topic  = "oms.cdc"
          }
        }
        resource "aws_dms_replication_task" "cdc" {
          replication_task_id = "cdc"
          migration_type      = "cdc"
          source_endpoint_arn = aws_dms_endpoint.oms.endpoint_arn
          target_endpoint_arn = aws_dms_endpoint.stream.endpoint_arn
          table_mappings = jsonencode({ rules = [
            { rule-type = "selection", rule-id = "1", rule-action = "include",
              object-locator = { schema-name = "oms", table-name = "%" } },
          ] })
        }
    '''))  # fmt: skip
    assert flows(result) == {("mysql://oms.db/oms", "kafka://oms.cdc")}
    (flow,) = result.flows
    assert flow.confidence < 0.9  # a wildcard: the whole database, not listed tables


def test_state_machine_tasks_in_openlineage(tmp_path: Path) -> None:
    result = _scan(tmp_path, {"flows/ops.asl.json": json.dumps(INTEGRATIONS)})
    events = OpenLineageExporter().events(result.graph, ExportContext(root=str(tmp_path)))
    copy = next(e for e in events if e["job"]["name"] == "ops.Copy")
    assert copy["run"]["facets"]["parent"]["job"]["name"] == "ops"
    assert copy["job"]["facets"]["jobType"]["jobType"] == "TASK"
    assert [d["job"]["name"] for d in copy["run"]["facets"]["jobDependencies"]["upstream"]] == ["ops.Query"]
