"""Member 4: CloudWatch-equivalent metrics recorder and alarm evaluator (Extension E)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.common.config import load_pipeline_config
from src.storage.data_lake import LocalS3Lake


def evaluate_cloudwatch_alarms(
    lake: LocalS3Lake,
    run_id: str,
    dq_report: dict[str, Any],
    ingestion_latency_seconds: float,
    freshness_lag_minutes: float = 0.0,
    run_success: bool = True,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    cfg = config or load_pipeline_config()
    mcfg = cfg["monitoring"]

    totals = dq_report.get("totals", {})
    total_in = max(1, int(totals.get("input_records", 0)))
    total_rej = int(totals.get("rejected_records", 0))
    rej_rate_pct = round((total_rej / total_in) * 100.0, 4) if totals.get("input_records", 0) else 0.0
    success_rate_pct = 100.0 if run_success else 0.0

    metrics = {
        "RunId": run_id,
        "Timestamp": datetime.now(timezone.utc).isoformat(),
        "SuccessfulRunPercentage": success_rate_pct,
        "IngestionLatencySeconds": round(ingestion_latency_seconds, 4),
        "RejectedRecordRatePct": rej_rate_pct,
        "FreshnessLagMinutes": round(freshness_lag_minutes, 2),
        "InputRecords": int(totals.get("input_records", 0)),
        "AcceptedRecords": int(totals.get("accepted_records", 0)),
        "RejectedRecords": total_rej,
        "DuplicateRecords": int(totals.get("duplicate_records", 0)),
        "LateEvents": int(totals.get("late_events", 0)),
    }

    alarms = [
        {
            "alarm_name": "MetroMart-PipelineFailureAlarm",
            "metric": "SuccessfulRunPercentage",
            "threshold": float(mcfg["min_success_rate_pct"]),
            "actual": success_rate_pct,
            "state": "OK" if success_rate_pct >= float(mcfg["min_success_rate_pct"]) else "ALARM",
        },
        {
            "alarm_name": "MetroMart-HighRejectionRateAlarm",
            "metric": "RejectedRecordRatePct",
            "threshold": float(mcfg["max_rejection_rate_pct"]),
            "actual": rej_rate_pct,
            "state": "OK" if rej_rate_pct <= float(mcfg["max_rejection_rate_pct"]) else "ALARM",
        },
        {
            "alarm_name": "MetroMart-IngestionLatencyAlarm",
            "metric": "IngestionLatencySeconds",
            "threshold": float(mcfg["max_ingestion_latency_seconds"]),
            "actual": metrics["IngestionLatencySeconds"],
            "state": "OK" if metrics["IngestionLatencySeconds"] <= float(mcfg["max_ingestion_latency_seconds"]) else "ALARM",
        },
        {
            "alarm_name": "MetroMart-FreshnessBreachAlarm",
            "metric": "FreshnessLagMinutes",
            "threshold": float(mcfg["max_freshness_lag_minutes"]),
            "actual": metrics["FreshnessLagMinutes"],
            "state": "OK" if metrics["FreshnessLagMinutes"] <= float(mcfg["max_freshness_lag_minutes"]) else "ALARM",
        },
    ]

    doc = {
        "namespace": "MetroMart/DataLake",
        "run_id": run_id,
        "metrics": metrics,
        "alarms": alarms,
        "any_alarm_firing": any(a["state"] == "ALARM" for a in alarms),
    }

    metrics_key = f"{lake.zones['metadata']}/cloudwatch_metrics/{run_id}_metrics.json"
    lake.put_bytes(
        json.dumps(doc, indent=2).encode("utf-8"),
        key=metrics_key,
        role="transformation",
        source="cloudwatch_metrics",
        run_id=run_id,
    )
    return doc
