"""Member 5: Failure classification taxonomy and retry eligibility policy."""

from __future__ import annotations

from typing import Any

from src.ingestion.contracts import SchemaDriftError
from src.storage.iam_simulator import PermissionDeniedError


class TransientStageError(RuntimeError):
    """Explicit transient failure eligible for automated retry with backoff."""


class QualityGateError(RuntimeError):
    """Raised when mandatory data quality or analytics validation gates fail."""


def classify_failure(exc: Exception) -> dict[str, Any]:
    if isinstance(exc, (TransientStageError, ConnectionError, TimeoutError)):
        return {
            "category": "TRANSIENT",
            "retryable": True,
            "error_type": type(exc).__name__,
            "message": str(exc),
            "remediation": "Automatic retry with exponential backoff; inspect network/service throttling if exhausted.",
        }
    if isinstance(exc, (PermissionDeniedError, PermissionError)):
        return {
            "category": "SECURITY_PERMISSION_DENIED",
            "retryable": False,
            "error_type": type(exc).__name__,
            "message": str(exc),
            "remediation": "Verify IAM role permissions and S3 bucket policy; do not retry blindly.",
        }
    if isinstance(exc, SchemaDriftError):
        return {
            "category": "SCHEMA_DRIFT",
            "retryable": False,
            "error_type": type(exc).__name__,
            "message": str(exc),
            "remediation": "Inspect quarantined schema-drift artifact and align producer contract or schema version.",
        }
    if isinstance(exc, QualityGateError):
        return {
            "category": "DATA_QUALITY_GATE",
            "retryable": False,
            "error_type": type(exc).__name__,
            "message": str(exc),
            "remediation": "Review rejection reports, PII protection, and Parquet outputs before promoting to analytics.",
        }
    if isinstance(exc, (FileNotFoundError, FileExistsError)):
        return {
            "category": "STORAGE_CONTRACT",
            "retryable": False,
            "error_type": type(exc).__name__,
            "message": str(exc),
            "remediation": "Verify source delivery path and immutable raw-zone naming rules.",
        }
    return {
        "category": "NON_RETRYABLE_ERROR",
        "retryable": False,
        "error_type": type(exc).__name__,
        "message": str(exc),
        "remediation": "Inspect stage traceback, fix root cause, and resume safely from the failed stage.",
    }
