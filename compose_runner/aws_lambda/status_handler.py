from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any, Dict, Optional

import boto3
from botocore.exceptions import ClientError

from compose_runner.aws_lambda.common import LambdaRequest

_SFN = boto3.client(
    "stepfunctions", region_name=os.environ.get("AWS_REGION", "us-east-1")
)
_S3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))

RESULTS_BUCKET_ENV = "RESULTS_BUCKET"
RESULTS_PREFIX_ENV = "RESULTS_PREFIX"
METADATA_FILENAME = "metadata.json"

# What a status response may carry from the execution output and from the
# task's metadata.json. Executions started before the state machine stopped
# writing it still hold the full ECS task description and the results bucket
# in their output, so both are filtered here as well as at the source.
PUBLIC_OUTPUT_FIELDS = ("status", "artifact_prefix", "meta_analysis_id")
PUBLIC_RESULT_FIELDS = (
    "artifact_prefix",
    "meta_analysis_id",
    "result_url",
    "compose_runner_version",
)

# Fail states in the state machine whose causes are written for users.
PUBLIC_FAILURE_ERRORS = frozenset(
    {"ComposeRunnerTaskFailed", "CostLimitExceeded", "CostCheckFailed"}
)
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


def _failure_message(status: str, description: Dict[str, Any]) -> Optional[str]:
    """A user-facing error for an execution that did not succeed, else None.

    Only causes written by the state machine's own Fail states are passed on:
    any other cause may be an ECS task description or an AWS error message.
    """
    if status == "FAILED" and description.get("error") in PUBLIC_FAILURE_ERRORS:
        cause = description.get("cause")
        if cause:
            return cause
    return FAILURE_MESSAGES.get(status)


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
    body: Dict[str, Any] = {
        "job_id": job_id,
        "status": status,
        "start_time": _serialize_dt(description["startDate"]),
    }
    if "stopDate" in description:
        body["stop_time"] = _serialize_dt(description["stopDate"])

    output_doc = _parse_output(description.get("output"))
    body["output"] = _pick(output_doc, PUBLIC_OUTPUT_FIELDS)

    artifact_prefix = description.get("name")
    if not artifact_prefix:
        raise ValueError(
            "Execution does not expose a name; cannot determine artifact prefix."
        )
    body["artifact_prefix"] = artifact_prefix

    if status in {"SUCCEEDED", "FAILED"}:
        bucket = os.environ.get(RESULTS_BUCKET_ENV)
        prefix = os.environ.get(RESULTS_PREFIX_ENV)

        if bucket and artifact_prefix:
            metadata = _load_metadata(bucket, prefix, artifact_prefix)
            if metadata:
                body["result"] = _pick(metadata, PUBLIC_RESULT_FIELDS)

    error = _failure_message(status, description)
    if error:
        body["error"] = error

    return request.respond(body)
