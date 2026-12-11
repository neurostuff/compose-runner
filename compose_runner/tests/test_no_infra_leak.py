"""Job status, outputs and logs explain runs without naming AWS infrastructure.

Compose serves what these handlers return, and the runner's log lines, to API
clients. Users need to see why a run failed or was killed: the ECS stop code
and reason, each container's exit code and reason, the Step Functions error
and cause, and the task's own error message and logs. None of it may carry the
AWS account id, network details, ARNs, the image registry path or the results
bucket.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict

import pytest
from botocore.exceptions import ClientError

from compose_runner import ecs_task
from compose_runner.aws_lambda import run_handler, run_summary, status_handler

ACCOUNT_ID = "123456789012"
BUCKET = "composerunnerstack-composerunnerresults-abc123"
EXECUTION_ARN = (
    f"arn:aws:states:us-east-1:{ACCOUNT_ID}:execution:"
    "ComposeRunnerStateMachine:artifact-1"
)
IMAGE = f"{ACCOUNT_ID}.dkr.ecr.us-east-1.amazonaws.com/compose-runner-ecs:1.2.3"
OOM_REASON = "OutOfMemoryError: Container killed due to memory usage"

RUN_FIELDS = {
    "artifact_prefix": "artifact-1",
    "meta_analysis_id": "abc123",
    "environment": "production",
    "task_size": "standard",
}


def ecs_task_description(
    exit_code=0,
    reason=None,
    stop_code="EssentialContainerExited",
    stopped_reason="Essential container in task exited",
):
    """An ECS task description as Step Functions returns it, abridged."""
    container = {
        "Name": "ComposeRunnerContainer",
        "Image": IMAGE,
        "ContainerArn": f"arn:aws:ecs:us-east-1:{ACCOUNT_ID}:container/c1",
        "TaskArn": f"arn:aws:ecs:us-east-1:{ACCOUNT_ID}:task/ComposeRunner/abc",
        "LastStatus": "STOPPED",
        "NetworkInterfaces": [
            {"AttachmentId": "a1", "PrivateIpv4Address": "10.0.1.23"}
        ],
        "RuntimeId": "abc-123",
    }
    if exit_code is not None:
        container["ExitCode"] = exit_code
    if reason is not None:
        container["Reason"] = reason
    task = {
        "Attachments": [
            {
                "Details": [
                    {"Name": "subnetId", "Value": "subnet-0a1b2c3d4e5f60718"},
                    {"Name": "networkInterfaceId", "Value": "eni-0123456789abcdef0"},
                    {"Name": "privateIPv4Address", "Value": "10.0.1.23"},
                ]
            }
        ],
        "ClusterArn": f"arn:aws:ecs:us-east-1:{ACCOUNT_ID}:cluster/ComposeRunner",
        "TaskArn": f"arn:aws:ecs:us-east-1:{ACCOUNT_ID}:task/ComposeRunner/abc",
        "TaskDefinitionArn": f"arn:aws:ecs:us-east-1:{ACCOUNT_ID}:task-definition/x:3",
        "Containers": [container],
        "Overrides": {
            "ContainerOverrides": [
                {
                    "Name": "ComposeRunnerContainer",
                    "Environment": [
                        {"Name": "NSC_KEY", "Value": ""},
                        {"Name": "NV_KEY", "Value": ""},
                        {"Name": "RESULTS_BUCKET", "Value": BUCKET},
                    ],
                }
            ]
        },
        "LastStatus": "STOPPED",
    }
    if stop_code is not None:
        task["StopCode"] = stop_code
    if stopped_reason is not None:
        task["StoppedReason"] = stopped_reason
    return task


FORBIDDEN = (
    ACCOUNT_ID,
    BUCKET,
    "arn:aws",
    "amazonaws.com",
    "compose-runner-ecs",
    "subnet-",
    "eni-",
    "10.0.1.23",
    "NSC_KEY",
    "NV_KEY",
    "Environment",
    "NetworkInterfaces",
    "compose-runner/results",
    "metadata_key",
    "artifacts_bucket",
)


def assert_no_infra(text: str) -> None:
    for needle in FORBIDDEN:
        assert needle not in text, f"{needle!r} leaked into: {text}"


# --- run_summary --------------------------------------------------------------


def test_summary_of_a_successful_run():
    summary = run_summary.handler(
        {**RUN_FIELDS, "ecs": ecs_task_description()}, context=None
    )

    assert summary == {
        **RUN_FIELDS,
        "ecs": {
            "StopCode": "EssentialContainerExited",
            "StoppedReason": "Essential container in task exited",
            "Containers": [{"Name": "ComposeRunnerContainer", "ExitCode": 0}],
        },
    }
    assert_no_infra(json.dumps(summary))


def test_summary_of_an_oom_killed_run():
    failure = {
        "Error": "States.TaskFailed",
        "Cause": json.dumps(ecs_task_description(exit_code=137, reason=OOM_REASON)),
    }
    summary = run_summary.handler({**RUN_FIELDS, "failure": failure}, context=None)

    assert summary == {
        **RUN_FIELDS,
        "ecs": {
            "StopCode": "EssentialContainerExited",
            "StoppedReason": "Essential container in task exited",
            "Containers": [
                {
                    "Name": "ComposeRunnerContainer",
                    "ExitCode": 137,
                    "Reason": OOM_REASON,
                }
            ],
        },
        "Error": "States.TaskFailed",
        "Cause": "Essential container in task exited; ComposeRunnerContainer "
        f"exited with code 137: {OOM_REASON}",
    }
    assert_no_infra(json.dumps(summary))


def test_summary_keeps_the_words_of_a_reason_that_names_the_image():
    task = ecs_task_description(
        exit_code=None,
        stop_code="TaskFailedToStart",
        stopped_reason=(
            "CannotPullContainerError: pull image manifest has been retried 5 "
            f"time(s): failed to resolve ref {IMAGE}: not found"
        ),
    )
    failure = {"Error": "States.TaskFailed", "Cause": json.dumps(task)}
    summary = run_summary.summarize_run({**RUN_FIELDS, "failure": failure})

    assert summary["ecs"]["StopCode"] == "TaskFailedToStart"
    assert summary["ecs"]["StoppedReason"] == (
        "CannotPullContainerError: pull image manifest has been retried 5 "
        "time(s): failed to resolve ref [redacted]: not found"
    )
    assert summary["ecs"]["Containers"] == [{"Name": "ComposeRunnerContainer"}]
    assert_no_infra(json.dumps(summary))


def test_summary_of_a_lambda_or_service_failure():
    lambda_cause = json.dumps(
        {
            "errorType": "AccessDeniedException",
            "errorMessage": f"User: arn:aws:sts::{ACCOUNT_ID}:assumed-role/x/y is "
            "not authorized to perform: ce:GetCostAndUsage",
            "stackTrace": ["  File \"/var/task/handler.py\", line 1"],
        }
    )
    summary = run_summary.summarize_run(
        {**RUN_FIELDS, "failure": {"Error": "Lambda.Unknown", "Cause": lambda_cause}}
    )
    assert summary["Error"] == "Lambda.Unknown"
    assert summary["Cause"] == (
        "AccessDeniedException: User: [redacted] is not authorized to perform: "
        "ce:GetCostAndUsage"
    )
    assert "ecs" not in summary

    service = run_summary.summarize_run(
        {
            **RUN_FIELDS,
            "failure": {
                "Error": "ECS.AmazonECSException",
                "Cause": "Capacity is unavailable at this time. (Service: AmazonECS; "
                "Status Code: 400; Request ID: 1a2b)",
            },
        }
    )
    assert service["Cause"].startswith("Capacity is unavailable at this time.")
    assert_no_infra(json.dumps([summary, service]))


def test_summarizing_a_summary_changes_nothing():
    failure = {
        "Error": "States.TaskFailed",
        "Cause": json.dumps(ecs_task_description(exit_code=137, reason=OOM_REASON)),
    }
    summary = run_summary.summarize_run({**RUN_FIELDS, "failure": failure})
    assert run_summary.summarize_run(summary) == summary
    assert run_summary.summarize_run(json.loads(json.dumps(summary))) == summary


# --- status_handler -----------------------------------------------------------

LEGACY_METADATA = {
    "artifact_prefix": "artifact-1",
    "meta_analysis_id": "abc123",
    "result_url": "https://compose.neurosynth.org/api/meta-analysis-results/r1",
    "artifacts_bucket": BUCKET,
    "artifacts_prefix": "compose-runner/results",
    "compose_runner_version": "1.2.3",
    "metadata_key": "compose-runner/results/artifact-1/metadata.json",
}

EXECUTION_INPUT = {
    **RUN_FIELDS,
    "no_upload": "false",
    "results": {"bucket": BUCKET, "prefix": "compose-runner/results"},
    "n_cores": "",
    "nsc_key": "",
    "nv_key": "",
}


def _http_event(payload: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "requestContext": {"http": {"method": "POST"}},
        "isBase64Encoded": False,
        "body": json.dumps(payload),
    }


class _Body:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self) -> bytes:
        return self._data


class _FakeS3:
    def get_object(self, Bucket, Key):
        return {"Body": _Body(json.dumps(LEGACY_METADATA).encode("utf-8"))}


def _status_body(monkeypatch, description):
    class FakeSFN:
        def describe_execution(self, executionArn):
            return description

    monkeypatch.setenv("RESULTS_BUCKET", BUCKET)
    monkeypatch.setenv("RESULTS_PREFIX", "compose-runner/results")
    monkeypatch.setattr(status_handler, "_SFN", FakeSFN())
    monkeypatch.setattr(status_handler, "_S3", _FakeS3())
    response = status_handler.handler(
        _http_event({"job_id": EXECUTION_ARN}), context=None
    )
    assert response["statusCode"] == 200
    body = json.loads(response["body"])
    assert "job_id" not in body
    assert_no_infra(json.dumps(body))
    return body


def _execution(status: str, **extra: Any) -> Dict[str, Any]:
    description = {
        "status": status,
        "name": "artifact-1",
        "startDate": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "stopDate": datetime(2026, 1, 1, 1, tzinfo=timezone.utc),
        "input": json.dumps(EXECUTION_INPUT),
    }
    description.update(extra)
    return description


OOM_SUMMARY = run_summary.summarize_run(
    {
        **RUN_FIELDS,
        "failure": {
            "Error": "States.TaskFailed",
            "Cause": json.dumps(ecs_task_description(exit_code=137, reason=OOM_REASON)),
        },
    }
)


def test_status_of_a_new_successful_execution(monkeypatch):
    output = run_summary.summarize_run(
        {**RUN_FIELDS, "ecs": ecs_task_description()}
    )
    body = _status_body(
        monkeypatch, _execution("SUCCEEDED", output=json.dumps(output))
    )

    assert body["output"] == output
    assert body["result"] == {
        "artifact_prefix": "artifact-1",
        "meta_analysis_id": "abc123",
        "result_url": LEGACY_METADATA["result_url"],
        "compose_runner_version": "1.2.3",
    }
    assert "error" not in body


def test_status_reads_results_where_the_execution_wrote_them(monkeypatch):
    # The bucket or prefix may have changed since the execution started.
    read = {}

    class RecordingS3:
        def get_object(self, Bucket, Key):
            read.update(Bucket=Bucket, Key=Key)
            return _FakeS3().get_object(Bucket, Key)

    class FakeSFN:
        def describe_execution(self, executionArn):
            return _execution("SUCCEEDED", output=json.dumps(RUN_FIELDS))

    monkeypatch.setenv("RESULTS_BUCKET", "a-newer-bucket")
    monkeypatch.setenv("RESULTS_PREFIX", "newer/prefix")
    monkeypatch.setattr(status_handler, "_SFN", FakeSFN())
    monkeypatch.setattr(status_handler, "_S3", RecordingS3())
    response = status_handler.handler(
        _http_event({"job_id": EXECUTION_ARN}), context=None
    )

    assert read == {
        "Bucket": BUCKET,
        "Key": "compose-runner/results/artifact-1/metadata.json",
    }
    body = json.loads(response["body"])
    assert body["result"]["result_url"] == LEGACY_METADATA["result_url"]
    assert_no_infra(response["body"])


def test_status_summarizes_a_legacy_successful_execution(monkeypatch):
    # The old ComposeRunnerOutput state copied the RUN_JOB result and the
    # results location into the output.
    legacy_output = {
        **RUN_FIELDS,
        "results": {"bucket": BUCKET, "prefix": "compose-runner/results"},
        "ecs": ecs_task_description(),
    }
    body = _status_body(
        monkeypatch, _execution("SUCCEEDED", output=json.dumps(legacy_output))
    )

    assert body["output"] == run_summary.summarize_run(
        {**RUN_FIELDS, "ecs": ecs_task_description()}
    )
    assert body["output"]["ecs"]["Containers"][0]["ExitCode"] == 0


def test_status_of_a_new_failed_execution(monkeypatch):
    body = _status_body(
        monkeypatch,
        _execution(
            "FAILED", error="ComposeRunnerFailed", cause=json.dumps(OOM_SUMMARY)
        ),
    )

    assert body["output"] == OOM_SUMMARY
    assert body["output"]["ecs"]["Containers"][0]["Reason"] == OOM_REASON
    assert body["error"] == OOM_SUMMARY["Cause"]


def test_status_summarizes_a_legacy_failed_execution(monkeypatch):
    # Before, an uncaught RUN_JOB failure made the task description the cause.
    body = _status_body(
        monkeypatch,
        _execution(
            "FAILED",
            error="States.TaskFailed",
            cause=json.dumps(ecs_task_description(exit_code=137, reason=OOM_REASON)),
        ),
    )

    assert body["output"] == OOM_SUMMARY
    assert body["error"] == OOM_SUMMARY["Cause"]


def test_status_of_a_cost_limit_failure(monkeypatch):
    body = _status_body(
        monkeypatch,
        _execution(
            "FAILED", error="CostLimitExceeded", cause="Monthly spend limit exceeded."
        ),
    )

    assert body["output"] == {
        **RUN_FIELDS,
        "Error": "CostLimitExceeded",
        "Cause": "Monthly spend limit exceeded.",
    }
    assert body["error"] == "Monthly spend limit exceeded."


@pytest.mark.parametrize(
    "status, message",
    [
        ("TIMED_OUT", "The meta-analysis run took too long and was stopped."),
        ("ABORTED", "The meta-analysis run was cancelled."),
    ],
)
def test_status_reports_other_endings(monkeypatch, status, message):
    body = _status_body(monkeypatch, _execution(status))
    assert body["output"] == RUN_FIELDS
    assert body["error"] == message


def test_status_not_found_does_not_echo_the_aws_message(monkeypatch):
    class FakeSFN:
        def describe_execution(self, executionArn):
            raise ClientError(
                {
                    "Error": {
                        "Code": "ExecutionDoesNotExist",
                        "Message": f"Execution Does Not Exist: '{EXECUTION_ARN}'",
                    }
                },
                "DescribeExecution",
            )

    monkeypatch.setattr(status_handler, "_SFN", FakeSFN())
    response = status_handler.handler(
        _http_event({"job_id": "unknown"}), context=None
    )

    assert response["statusCode"] == 404
    assert json.loads(response["body"])["error"] == "Job not found."
    assert_no_infra(response["body"])


# --- run_handler logs -----------------------------------------------------------


def test_submit_logs_name_no_execution_arn(monkeypatch, caplog):
    class FakeSFN:
        def start_execution(self, **kwargs):
            return {"executionArn": EXECUTION_ARN}

        class exceptions:
            class ExecutionAlreadyExists(Exception):
                pass

    monkeypatch.setattr(run_handler, "_SFN_CLIENT", FakeSFN())
    monkeypatch.setattr(run_handler, "_select_task_size", lambda *args: "standard")
    monkeypatch.setenv(
        "STATE_MACHINE_ARN",
        f"arn:aws:states:us-east-1:{ACCOUNT_ID}:stateMachine:ComposeRunner",
    )
    monkeypatch.setenv("RESULTS_BUCKET", BUCKET)

    with caplog.at_level(logging.INFO):
        response = run_handler.handler(
            _http_event({"meta_analysis_id": "abc123"}), context=None
        )

    assert response["statusCode"] == 202
    assert "workflow.queued" in caplog.text
    assert_no_infra(caplog.text)


def test_submit_failure_logs_name_no_state_machine(monkeypatch, caplog):
    class FakeSFN:
        def start_execution(self, **kwargs):
            raise ClientError(
                {
                    "Error": {
                        "Code": "StateMachineDoesNotExist",
                        "Message": "State Machine Does Not Exist: "
                        f"'arn:aws:states:us-east-1:{ACCOUNT_ID}:stateMachine:x'",
                    }
                },
                "StartExecution",
            )

        class exceptions:
            class ExecutionAlreadyExists(Exception):
                pass

    monkeypatch.setattr(run_handler, "_SFN_CLIENT", FakeSFN())
    monkeypatch.setattr(run_handler, "_select_task_size", lambda *args: "standard")
    monkeypatch.setenv("STATE_MACHINE_ARN", "arn:aws:states:x")

    with caplog.at_level(logging.INFO):
        response = run_handler.handler(
            _http_event({"meta_analysis_id": "abc123"}), context=None
        )

    assert response["statusCode"] == 500
    assert "StateMachineDoesNotExist" in caplog.text
    assert_no_infra(caplog.text)


# --- ecs_task logs and metadata ---------------------------------------------------


class _RecordingS3:
    def __init__(self) -> None:
        self.objects: Dict[str, bytes] = {}

    def upload_file(self, filename, bucket, key):
        self.objects[key] = b"file"

    def put_object(self, Bucket, Key, Body, ContentType):
        self.objects[Key] = Body


def _run_task(monkeypatch, tmp_path, run_compose):
    records = []

    class Capture(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    capture = Capture()
    ecs_task.logger.addHandler(capture)
    s3 = _RecordingS3()
    monkeypatch.setattr(ecs_task, "_S3_CLIENT", s3)
    monkeypatch.setattr(ecs_task, "run_compose", run_compose)
    monkeypatch.setattr(ecs_task, "Path", lambda *a: tmp_path.joinpath(*a[1:]))
    monkeypatch.setenv("ARTIFACT_PREFIX", "artifact-1")
    monkeypatch.setenv("META_ANALYSIS_ID", "abc123")
    monkeypatch.setenv("RESULTS_BUCKET", BUCKET)
    monkeypatch.setenv("RESULTS_PREFIX", "compose-runner/results")
    error = None
    try:
        ecs_task.main()
    except Exception as exc:  # noqa: broad-except
        error = exc
    finally:
        ecs_task.logger.removeHandler(capture)
    return records, s3, error


def test_task_logs_and_metadata_name_no_bucket(monkeypatch, tmp_path):
    def run_compose(**kwargs):
        (tmp_path / "artifact-1" / "map.nii.gz").write_bytes(b"x")
        return LEGACY_METADATA["result_url"], None

    records, s3, error = _run_task(monkeypatch, tmp_path, run_compose)

    assert error is None
    events = [json.loads(line)["message"] for line in records]
    assert events == [
        "workflow.start",
        "workflow.completed",
        "artifacts.uploaded",
        "metadata.written",
        "workflow.success",
    ]
    metadata = json.loads(s3.objects["compose-runner/results/artifact-1/metadata.json"])
    assert metadata == {
        "artifact_prefix": "artifact-1",
        "meta_analysis_id": "abc123",
        "result_url": LEGACY_METADATA["result_url"],
        "compose_runner_version": metadata["compose_runner_version"],
    }
    for line in records + [json.dumps(metadata)]:
        assert_no_infra(line)


def test_task_failure_log_keeps_the_error_message(monkeypatch, tmp_path):
    message = "Column 'included' not found in annotation for analysis xyz"

    def run_compose(**kwargs):
        raise ValueError(message)

    records, _, error = _run_task(monkeypatch, tmp_path, run_compose)

    # The task re-raises, so its traceback is printed and it exits non-zero.
    assert isinstance(error, ValueError)
    failed = [json.loads(line) for line in records if "workflow.failed" in line]
    assert failed == [
        {"artifact_prefix": "artifact-1", "message": "workflow.failed", "error": message}
    ]
