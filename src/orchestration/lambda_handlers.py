"""AWS Lambda handler adapters matching Step Functions ASL task states.

Ready for AWS deployment (not auto-deployed). In production AWS Step Functions, each
Lambda wraps the same domain modules used by the local Python orchestrator.
"""

from __future__ import annotations

from typing import Any

from src.orchestration.failure_classifier import classify_failure
from src.orchestration.state_machine import generate_run_id


def generate_run_id_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return {"run_id": event.get("run_id") or generate_run_id()}


def failure_classifier_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    err_obj = event.get("error", {})
    err_type = str(err_obj.get("Error", "RuntimeError"))
    cause = str(err_obj.get("Cause", "Unknown failure"))
    info = classify_failure(RuntimeError(f"{err_type}: {cause}"))
    return {
        "run_id": event.get("run_context", {}).get("Payload", {}).get("run_id"),
        "raw_error": err_obj,
        "classification": info,
    }
