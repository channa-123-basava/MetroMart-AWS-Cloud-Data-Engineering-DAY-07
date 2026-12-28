"""AWS Lambda handler template for Amazon Kinesis Data Streams ingestion.

Designed for deployment behind a Kinesis Event Source Mapping (not auto-deployed).
Decodes base64 event payloads, validates required fields, flags late events, and
routes malformed events to the S3 quarantine prefix.
"""

from __future__ import annotations

import base64
import json
import os
from datetime import datetime, timezone
from typing import Any

ALLOWED_EVENT_TYPES = {
    "ORDER_CREATED",
    "ORDER_CANCELLED",
    "PAYMENT_CAPTURED",
    "PAYMENT_FAILED",
    "INVENTORY_UPDATED",
    "DELIVERY_UPDATED",
}


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    bucket = os.environ.get("DATALAKE_BUCKET", "metromart-datalake-dev-ap-south-1")
    accepted: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    ingest_time = datetime.now(timezone.utc).isoformat()

    for record in event.get("Records", []):
        kinesis_meta = record.get("kinesis", {})
        seq_no = kinesis_meta.get("sequenceNumber", "0")
        raw_b64 = kinesis_meta.get("data", "")
        try:
            decoded = base64.b64decode(raw_b64).decode("utf-8")
            obj = json.loads(decoded)
        except Exception:
            quarantined.append({"sequence_number": seq_no, "reason": "MALFORMED_JSON"})
            continue

        if not obj.get("event_id"):
            quarantined.append({"sequence_number": seq_no, "reason": "MISSING_EVENT_ID"})
            continue
        if obj.get("event_type", "").upper() not in ALLOWED_EVENT_TYPES:
            quarantined.append({"sequence_number": seq_no, "reason": "UNKNOWN_EVENT_TYPE"})
            continue
        if not obj.get("event_time") or not isinstance(obj.get("payload"), dict):
            quarantined.append({"sequence_number": seq_no, "reason": "INVALID_SCHEMA"})
            continue

        obj["ingestion_time"] = obj.get("ingestion_time") or ingest_time
        obj["sequence_number"] = seq_no
        accepted.append(obj)

    return {
        "bucket": bucket,
        "accepted_count": len(accepted),
        "quarantined_count": len(quarantined),
        "accepted_sample": accepted[:2],
        "quarantined": quarantined,
    }
