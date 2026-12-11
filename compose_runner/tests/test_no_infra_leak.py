"""Job status, logs and stored results must not name AWS infrastructure.

Compose serves what these handlers return, and the runner's log lines, to API
clients. None of it may carry the AWS account id, network details, the results
bucket, execution ARNs or the names or values of the upload keys.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict

import pytest
from botocore.exceptions import ClientError

from compose_runner import ecs_task
from compose_runner.aws_lambda import run_handler, status_handler

ACCOUNT_ID = "123456789012"
BUCKET = "composerunnerstack-composerunnerresults-abc123"
EXECUTION_ARN = (
    f"arn:aws:states:us-east-1:{ACCOUNT_ID}:execution:"
    "ComposeRunnerStateMachine:artifact-1"
)

# What an execution started before this change holds as its output: the ECS
# RunTask (RUN_JOB) result and the results location, as the old
# ComposeRunnerOutput state copied them.
LEGACY_EXECUTION_OUTPUT = {
    "artifact_prefix": "artifact-1",
    "meta_analysis_id": "abc123",
    "environment": "production",
    "task_size": "standard",
    "results": {"bucket": BUCKET, "prefix": "compose-runner/results"},
    "ecs": {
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
        "Overrides": {
            "ContainerOverrides": [
                {
                    "Environment": [
                        {"Name": "NSC_KEY", "Value": ""},
                        {"Name": "NV_KEY", "Value": ""},
                        {"Name": "RESULTS_BUCKET", "Value": BUCKET},
                    ]
                }
            ]
        },
    },
}

# What metadata.json held before this change.
LEGACY_METADATA = {
    "artifact_prefix": "artifact-1",
    "meta_analysis_id": "abc123",
    "result_url": "https://compose.neurosynth.org/api/meta-analysis-results/r1",
    "artifacts_bucket": BUCKET,
    "artifacts_prefix": "compose-runner/results",
    "compose_runner_version": "1.2.3",
    "metadata_key": "compose-runner/results/artifact-1/metadata.json",
}

FORBIDDEN = (
    ACCOUNT_ID,
    BUCKET,
    "arn:aws",
    "subnet-",
    "eni-",
    "10.0.1.23",
    "NSC_KEY",
    "NV_KEY",
    "metadata_key",
    "artifacts_bucket",
)


def assert_no_infra(text: str) -> None:
    for needle in FORBIDDEN:
        assert needle not in text, f"{needle!r} leaked into: {text}"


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
    def __init__(self, metadata: Dict[str, Any]) -> None:
        self.metadata = metadata

    def get_object(self, Bucket, Key):
        return {"Body": _Body(json.dumps(self.metadata).encode("utf-8"))}


def _status_body(monkeypatch, description, metadata=LEGACY_METADATA):
    class FakeSFN:
        def describe_execution(self, executionArn):
            return description

    monkeypatch.setenv("RESULTS_BUCKET", BUCKET)
    monkeypatch.setenv("RESULTS_PREFIX", "compose-runner/results")
    monkeypatch.setattr(status_handler, "_SFN", FakeSFN())
    monkeypatch.setattr(status_handler, "_S3", _FakeS3(metadata))
    response = status_handler.handler(
        _http_event({"job_id": EXECUTION_ARN}), context=None
    )
    body = json.loads(response["body"])
    # The caller's own job id is echoed back; nothing else may name AWS.
    body.pop("job_id")
    return response["statusCode"], body


def _execution(status: str, **extra: Any) -> Dict[str, Any]:
    description = {
        "status": status,
        "name": "artifact-1",
        "startDate": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "stopDate": datetime(2026, 1, 1, 1, tzinfo=timezone.utc),
        "input": json.dumps({"results": {"bucket": BUCKET}, "nsc_key": ""}),
    }
    description.update(extra)
    return description


def test_status_filters_a_legacy_execution_output(monkeypatch):
    code, body = _status_body(
        monkeypatch,
        _execution("SUCCEEDED", output=json.dumps(LEGACY_EXECUTION_OUTPUT)),
    )

    assert code == 200
    assert body["output"] == {
        "artifact_prefix": "artifact-1",
        "meta_analysis_id": "abc123",
    }
    assert body["result"] == {
        "artifact_prefix": "artifact-1",
        "meta_analysis_id": "abc123",
        "result_url": LEGACY_METADATA["result_url"],
        "compose_runner_version": "1.2.3",
    }
    assert_no_infra(json.dumps(body))


def test_status_passes_on_the_new_execution_output(monkeypatch):
    output = {
        "status": "SUCCEEDED",
        "artifact_prefix": "artifact-1",
        "meta_analysis_id": "abc123",
    }
    code, body = _status_body(
        monkeypatch, _execution("SUCCEEDED", output=json.dumps(output))
    )

    assert code == 200
    assert body["output"] == output
    assert body["result"]["result_url"] == LEGACY_METADATA["result_url"]
    assert_no_infra(json.dumps(body))


def test_status_does_not_pass_on_an_ecs_failure_cause(monkeypatch):
    # A RUN_JOB failure that was not caught has the task description as cause.
    code, body = _status_body(
        monkeypatch,
        _execution(
            "FAILED",
            error="States.TaskFailed",
            cause=json.dumps(LEGACY_EXECUTION_OUTPUT["ecs"]),
        ),
    )

    assert code == 200
    assert body["error"] == "The meta-analysis run failed."
    assert_no_infra(json.dumps(body))


@pytest.mark.parametrize(
    "error, cause",
    [
        (
            "ComposeRunnerTaskFailed",
            "The meta-analysis task failed. See the job logs for the error.",
        ),
        ("CostLimitExceeded", "Monthly spend limit exceeded."),
    ],
)
def test_status_passes_on_the_state_machines_own_failure_cause(
    monkeypatch, error, cause
):
    code, body = _status_body(
        monkeypatch, _execution("FAILED", error=error, cause=cause)
    )

    assert code == 200
    assert body["error"] == cause


@pytest.mark.parametrize(
    "status, message",
    [
        ("TIMED_OUT", "The meta-analysis run took too long and was stopped."),
        ("ABORTED", "The meta-analysis run was cancelled."),
    ],
)
def test_status_reports_other_endings(monkeypatch, status, message):
    code, body = _status_body(monkeypatch, _execution(status))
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


def test_submit_logs_name_no_execution_arn(monkeypatch, caplog):
    class FakeSFN:
        def start_execution(self, **kwargs):
            return {"executionArn": EXECUTION_ARN}

        class exceptions:
            class ExecutionAlreadyExists(Exception): ...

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
                        "Message": f"State Machine Does Not Exist: "
                        f"'arn:aws:states:us-east-1:{ACCOUNT_ID}:stateMachine:x'",
                    }
                },
                "StartExecution",
            )

        class exceptions:
            class ExecutionAlreadyExists(Exception): ...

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
    monkeypatch.setenv("NSC_KEY", "secret-nsc-value")
    monkeypatch.setenv("NV_KEY", "secret-nv-value")
    try:
        ecs_task.main()
    finally:
        ecs_task.logger.removeHandler(capture)
    return records, s3


def test_task_logs_and_metadata_name_no_bucket(monkeypatch, tmp_path):
    def run_compose(**kwargs):
        (tmp_path / "artifact-1" / "map.nii.gz").write_bytes(b"x")
        return LEGACY_METADATA["result_url"], None

    records, s3 = _run_task(monkeypatch, tmp_path, run_compose)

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
        assert "secret-nsc-value" not in line
        assert "secret-nv-value" not in line


def test_task_failure_log_is_redacted(monkeypatch, tmp_path):
    def run_compose(**kwargs):
        raise RuntimeError(
            f"Failed to upload /tmp/x to {BUCKET}/compose-runner/results/x: "
            f"User: arn:aws:sts::{ACCOUNT_ID}:assumed-role/TaskRole/abc is not "
            f"authorized (s3://{BUCKET}/x, key secret-nsc-value)"
        )

    records = []

    class Capture(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    capture = Capture()
    ecs_task.logger.addHandler(capture)
    try:
        with pytest.raises(RuntimeError):
            _run_task(monkeypatch, tmp_path, run_compose)
    finally:
        ecs_task.logger.removeHandler(capture)

    failed = [json.loads(line) for line in records if "workflow.failed" in line]
    assert len(failed) == 1
    assert "Failed to upload" in failed[0]["error"]
    assert "[redacted]" in failed[0]["error"]
    for line in records:
        assert_no_infra(line)
        assert "secret-nsc-value" not in line
