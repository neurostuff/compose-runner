"""Summarize a run for the execution output: why it ended, without infrastructure.

The state machine invokes ``handler`` after the ECS task, or after a failure,
and its return value becomes the execution output (on success) or the
execution's cause (on failure). The status handler applies ``summarize_run``
again, which also covers executions recorded before this summary existed.

What is kept explains a failed or killed run: the task's ``StopCode`` and
``StoppedReason``, each container's ``Name``, ``ExitCode`` and ``Reason``
(an OOM kill reads "OutOfMemoryError: Container killed due to memory usage"),
and the Step Functions ``Error`` and ``Cause``. What is dropped is the rest of
the ECS task description: ARNs, subnet, ENI, IP addresses, the container
environment, the image path. Free text keeps its words with any
infrastructure values in it replaced by ``[redacted]``.

Field names and nesting follow the ECS task description that the execution
output used to carry under ``ecs``, so readers of that output keep working.
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Optional

RUN_FIELDS = ("artifact_prefix", "meta_analysis_id", "environment", "task_size")

_REDACTIONS = (
    re.compile(r"arn:aws[a-z-]*:[^\s\"',]*"),
    re.compile(r"s3://[^\s\"',]*"),
    # Hosts such as <account>.dkr.ecr.<region>.amazonaws.com, with any path.
    re.compile(r"[\w.-]+\.amazonaws\.com(?:/[^\s\"',]*[^\s\"',:;.)])?"),
    re.compile(r"\b(?:subnet|eni|sg|vpc)-[0-9a-f]{6,}\b"),
    re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"),
    re.compile(r"\b\d{12}\b"),
)


def redact(text: Any) -> Optional[str]:
    """Replace infrastructure values in free text; keep everything else."""
    if text is None:
        return None
    text = str(text)
    for pattern in _REDACTIONS:
        text = pattern.sub("[redacted]", text)
    return text


def _get(doc: Dict[str, Any], name: str) -> Any:
    """Read an ECS field in Step Functions (PascalCase) or API (camelCase) form."""
    if name in doc:
        return doc[name]
    return doc.get(name[0].lower() + name[1:])


def _looks_like_task(doc: Any) -> bool:
    return isinstance(doc, dict) and any(
        _get(doc, field) is not None
        for field in ("Containers", "StopCode", "StoppedReason", "TaskArn")
    )


def summarize_task(task: Dict[str, Any]) -> Dict[str, Any]:
    """The fields of an ECS task description that say why it stopped."""
    summary: Dict[str, Any] = {}
    for field in ("StopCode", "StoppedReason"):
        value = _get(task, field)
        if value is not None:
            summary[field] = redact(value)

    containers: List[Dict[str, Any]] = []
    for container in _get(task, "Containers") or []:
        if not isinstance(container, dict):
            continue
        entry: Dict[str, Any] = {}
        name = _get(container, "Name")
        if name is not None:
            entry["Name"] = redact(name)
        exit_code = _get(container, "ExitCode")
        if isinstance(exit_code, int) and not isinstance(exit_code, bool):
            entry["ExitCode"] = exit_code
        reason = _get(container, "Reason")
        if reason is not None:
            entry["Reason"] = redact(reason)
        if entry:
            containers.append(entry)
    if containers:
        summary["Containers"] = containers
    return summary


def describe_task(task: Dict[str, Any]) -> str:
    """One line on why a task stopped, from its summary."""
    parts = [task["StoppedReason"]] if task.get("StoppedReason") else []
    for container in task.get("Containers") or []:
        detail = container.get("Name") or "container"
        if "ExitCode" in container:
            detail += f" exited with code {container['ExitCode']}"
        if container.get("Reason"):
            detail += f": {container['Reason']}"
        parts.append(detail)
    if not parts and task.get("StopCode"):
        parts.append(task["StopCode"])
    return "; ".join(parts)


def _parse_json(text: Any) -> Any:
    if not isinstance(text, str):
        return text
    try:
        return json.loads(text)
    except ValueError:
        return text


def _summarize_failure(failure: Dict[str, Any]) -> Dict[str, Any]:
    """``Error`` and a readable ``Cause``; for an ECS failure, its task summary too."""
    result: Dict[str, Any] = {}
    error = failure.get("Error")
    if error is not None:
        result["Error"] = redact(error)

    cause = _parse_json(failure.get("Cause"))
    if _looks_like_task(cause):
        # An ECS task failure's cause is the whole task description.
        task = summarize_task(cause)
        result["ecs"] = task
        result["Cause"] = describe_task(task)
    elif isinstance(cause, dict):
        # A Lambda failure's cause: {"errorType", "errorMessage", "stackTrace"}.
        message = cause.get("errorMessage")
        kind = cause.get("errorType")
        text = ": ".join(str(part) for part in (kind, message) if part)
        if text:
            result["Cause"] = redact(text)
    elif cause is not None:
        result["Cause"] = redact(cause)
    return result


def summarize_run(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Build the public summary of a run from execution state or output.

    ``doc`` may hold the run fields, ``ecs`` (an ECS task description or a
    summary of one), and a failure as ``failure: {Error, Cause}`` or as
    top-level ``Error``/``Cause``. Summarizing a summary returns it unchanged.
    """
    if not isinstance(doc, dict):
        return {}
    summary: Dict[str, Any] = {}
    for field in RUN_FIELDS:
        value = doc.get(field)
        if isinstance(value, str) and value:
            summary[field] = redact(value)

    if isinstance(doc.get("ecs"), dict):
        task = summarize_task(doc["ecs"])
        if task:
            summary["ecs"] = task

    failure = doc.get("failure")
    if not isinstance(failure, dict) and ("Error" in doc or "Cause" in doc):
        failure = {"Error": doc.get("Error"), "Cause": doc.get("Cause")}
    if isinstance(failure, dict):
        details = _summarize_failure(failure)
        task = details.pop("ecs", None)
        if task:
            summary.setdefault("ecs", task)
        summary.update(details)
    return summary


def handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    return summarize_run(event)
