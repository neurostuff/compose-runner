from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any, Dict, Optional

import boto3
from botocore.exceptions import ClientError

from compose_runner.aws_lambda.common import LambdaRequest
from compose_runner.aws_lambda.run_summary import RUN_FIELDS, summarize_run

_SFN = boto3.client(
    "stepfunctions", region_name=os.environ.get("AWS_REGION", "us-east-1")
)
_S3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))

RESULTS_BUCKET_ENV = "RESULTS_BUCKET"
RESULTS_PREFIX_ENV = "RESULTS_PREFIX"
METADATA_FILENAME = "metadata.json"

# What a status response may carry from the task's metadata.json.
PUBLIC_RESULT_FIELDS = (
    "artifact_prefix",
    "meta_analysis_id",
    "result_url",
    "compose_runner_version",
)

# The state machine's Fail state whose cause is a run summary, as JSON.
SUMMARIZED_FAILURE_ERROR = "ComposeRunnerFailed"
FAILURE_MESSAGES = {
    "FAILED": "The meta-analysis run failed.",
    "TIMED_OUT": "The meta-analysis run took too long and was stopped.",
    "ABORTED": "The meta-analysis run was cancelled.",
}


def _serialize_dt(value: datetime) -> str:
    return value.astimezone().isoformat()


def _metadata_key(prefix: Optional[str], artifact_prefix: str) -> str:
    if prefix:
        return f"{prefix.rstrip('/')}/{artifact_prefix}/{METADATA_FILENAME}"
    return f"{artifact_prefix}/{METADATA_FILENAME}"


def _load_metadata(
    bucket: str, prefix: Optional[str], artifact_prefix: str
) -> Optional[Dict[str, Any]]:
    key = _metadata_key(prefix, artifact_prefix)
    try:
        response = _S3.get_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] in {"NoSuchKey", "404"}:
            return None
        raise
    data = response["Body"].read()
    return json.loads(data.decode("utf-8"))


def _parse_output(output: Optional[str]) -> Dict[str, Any]:
    if not output:
        return {}
    try:
        doc = json.loads(output)
    except json.JSONDecodeError:
        return {}
    return doc if isinstance(doc, dict) else {}


def _pick(doc: Dict[str, Any], fields: tuple) -> Dict[str, Any]:
    return {field: doc[field] for field in fields if doc.get(field) is not None}


def _run_output(status: str, description: Dict[str, Any]) -> Dict[str, Any]:
    """The run summary for an execution, from its output or its failure.

    Executions recorded before the state machine summarized runs hold the full
    ECS task description in their output (or, when they failed, in their
    cause): summarize_run reduces those to the same summary.
    """
    if status == "SUCCEEDED":
        return summarize_run(_parse_output(description.get("output")))

    # The execution input names the run; only the run fields are read from it.
    doc = _pick(_parse_output(description.get("input")), RUN_FIELDS)
    error = description.get("error")
    cause = description.get("cause")
    summarized = _parse_output(cause) if error == SUMMARIZED_FAILURE_ERROR else {}
    if summarized:
        doc.update(summarized)
    elif error is not None or cause is not None:
        doc["failure"] = {"Error": error, "Cause": cause}
    return summarize_run(doc)


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    request = LambdaRequest.parse(event)
    payload = request.payload

    job_id = payload.get("job_id")
    if not job_id:
        message = "Request payload must include 'job_id'."
        if request.is_http:
            return request.bad_request(message, status_code=400)
        raise KeyError(message)

    try:
        description = _SFN.describe_execution(executionArn=job_id)
    except ClientError as error:
        # AWS error messages name the execution ARN: return a fixed message.
        not_found = error.response["Error"]["Code"] == "ExecutionDoesNotExist"
        body = {
            "status": "FAILED",
            "error": "Job not found." if not_found else "Could not read job status.",
        }
        if request.is_http:
            return request.respond(body, status_code=404 if not_found else 500)
        raise

    status = description["status"]
    # The job id is the execution ARN, which names the AWS account: it is not
    # echoed back.
    body: Dict[str, Any] = {
        "status": status,
        "start_time": _serialize_dt(description["startDate"]),
    }
    if "stopDate" in description:
        body["stop_time"] = _serialize_dt(description["stopDate"])

    output_doc = _run_output(status, description)
    body["output"] = output_doc

    artifact_prefix = description.get("name")
    if not artifact_prefix:
        raise ValueError(
            "Execution does not expose a name; cannot determine artifact prefix."
        )
    body["artifact_prefix"] = artifact_prefix

    if status in {"SUCCEEDED", "FAILED"}:
        # Where this execution wrote its results, as recorded in its input;
        # the input is read here only and never returned.
        results = _parse_output(description.get("input")).get("results")
        results = results if isinstance(results, dict) else {}
        bucket = results.get("bucket") or os.environ.get(RESULTS_BUCKET_ENV)
        prefix = results.get("prefix") or os.environ.get(RESULTS_PREFIX_ENV)

        if bucket and artifact_prefix:
            metadata = _load_metadata(bucket, prefix, artifact_prefix)
            if metadata:
                body["result"] = _pick(metadata, PUBLIC_RESULT_FIELDS)

    if status in FAILURE_MESSAGES:
        body["error"] = output_doc.get("Cause") or FAILURE_MESSAGES[status]

    return request.respond(body)
