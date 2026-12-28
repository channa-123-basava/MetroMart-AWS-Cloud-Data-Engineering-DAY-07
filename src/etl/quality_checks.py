"""Member 3: Reusable data quality helpers, timestamp/status standardisation, PII masking & DQ reports."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from typing import Any

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

TS_FORMATS = [
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%d %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
    "%m-%d-%Y %H:%M:%S",
    "%Y-%m-%d",
]


def parse_mixed_timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    raw = str(value).strip()
    if not raw or raw.lower() in {"nan", "none", "null"}:
        return None
    iso_candidate = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        dt = datetime.fromisoformat(iso_candidate)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except ValueError:
        pass
    for fmt in TS_FORMATS:
        try:
            dt = datetime.strptime(raw, fmt)
            return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        except ValueError:
            continue
    return None


def mask_email(email: str) -> str:
    parts = email.strip().split("@", 1)
    if len(parts) != 2:
        return "***"
    local, domain = parts
    head = local[0] if local else "*"
    return f"{head}***@{domain.lower()}"


def hash_email(email: str, salt: str) -> str:
    normalized = f"{salt}:{email.strip().lower()}".encode("utf-8")
    return hashlib.sha256(normalized).hexdigest()


def is_valid_email(value: Any) -> bool:
    if value is None:
        return False
    return bool(EMAIL_RE.match(str(value).strip()))


def safe_int(value: Any) -> int | None:
    if value is None:
        return None
    raw = str(value).strip()
    if raw == "":
        return None
    try:
        f = float(raw)
        if not f.is_integer():
            return None
        return int(f)
    except (ValueError, TypeError):
        return None


def safe_float(value: Any) -> float | None:
    if value is None:
        return None
    raw = str(value).strip()
    if raw == "":
        return None
    try:
        return float(raw)
    except (ValueError, TypeError):
        return None


def standardise_enum(value: Any, mapping: dict[str, str], allowed: set[str]) -> str | None:
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    low = raw.lower()
    if low in mapping:
        mapped = mapping[low]
        return mapped if mapped in allowed else None
    up = raw.upper()
    return up if up in allowed else None


def build_dq_summary(
    source: str,
    input_count: int,
    accepted_count: int,
    rejected_count: int,
    duplicate_count: int,
    reason_counts: dict[str, int],
    late_event_count: int = 0,
    affected_partitions: list[str] | None = None,
    schema_version: str = "1.0",
) -> dict[str, Any]:
    reconciled = input_count == (accepted_count + rejected_count + duplicate_count)
    rejection_rate_pct = round((rejected_count / input_count) * 100.0, 4) if input_count else 0.0
    duplicate_rate_pct = round((duplicate_count / input_count) * 100.0, 4) if input_count else 0.0
    return {
        "source": source,
        "schema_version": schema_version,
        "input_records": input_count,
        "accepted_records": accepted_count,
        "rejected_records": rejected_count,
        "duplicate_records": duplicate_count,
        "reconciled": reconciled,
        "rejection_rate_pct": rejection_rate_pct,
        "duplicate_rate_pct": duplicate_rate_pct,
        "late_event_count": late_event_count,
        "rejection_reasons": reason_counts,
        "affected_partitions": sorted(affected_partitions or []),
    }
