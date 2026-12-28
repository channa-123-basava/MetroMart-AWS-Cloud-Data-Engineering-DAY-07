"""Member 2: Reproducible Kinesis-equivalent streaming event simulator with checkpointing & late-event detection."""

from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from src.common.config import load_data_contracts
from src.ingestion.ingestion_ledger import IngestionLedger
from src.storage.data_lake import LocalS3Lake, sha256_file


def _parse_iso_ts(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _load_checkpoint(ckpt_path: Path) -> dict[str, Any]:
    if not ckpt_path.exists():
        return {"shard_id": "shardId-000000000000", "last_sequence_number": 0, "file_offsets": {}}
    with ckpt_path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def _save_checkpoint(ckpt_path: Path, data: dict[str, Any]) -> None:
    ckpt_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = ckpt_path.with_suffix(".json.tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2)
    tmp.replace(ckpt_path)


def ingest_stream_events(
    lake: LocalS3Lake,
    stream_file: Path,
    run_id: str,
    ledger: IngestionLedger | None = None,
    ingest_date: str | None = None,
    lookback_days: int = 7,
    contracts: dict[str, Any] | None = None,
    role: str = "ingestion",
    resume_from_checkpoint: bool = False,
) -> dict[str, Any]:
    """Ingests NDJSON stream events with durable offsets, dedup, late-event detection, and quarantine."""
    t0 = time.perf_counter()
    if not stream_file.exists():
        raise FileNotFoundError(f"Stream file not found: {stream_file}")

    ledger = ledger or IngestionLedger(lake.root / lake.zones["metadata"] / "ingestion_ledger.db")
    contract_data = contracts or load_data_contracts()
    allowed_types = set(
        contract_data["sources"]["stream_events"]["allowed_values"]["event_type"]
    )
    date_part = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    ckpt_path = lake.root / lake.zones["checkpoints"] / "stream_events_checkpoint.json"
    checkpoint = _load_checkpoint(ckpt_path)
    file_checksum = sha256_file(stream_file)

    # Check exact file replay first
    if ledger.has_file_checksum("stream_events", file_checksum) and not resume_from_checkpoint:
        ledger.record_file(
            source="stream_events",
            file_name=stream_file.name,
            sha256=file_checksum,
            raw_key=None,
            run_id=run_id,
            row_count=0,
            status="DUPLICATE_SKIPPED",
            schema_status="SKIPPED_DUPLICATE",
            is_duplicate_delivery=True,
        )
        return {
            "run_id": run_id,
            "file_name": stream_file.name,
            "sha256": file_checksum,
            "status": "DUPLICATE_SKIPPED",
            "is_duplicate_delivery": True,
            "input_records": 0,
            "accepted_records": 0,
            "duplicate_records": 0,
            "quarantined_records": 0,
            "late_events": 0,
            "late_backfill_eligible": 0,
            "late_beyond_lookback": 0,
            "quarantine_reasons": {},
            "raw_key": None,
            "checkpoint": checkpoint,
            "duration_seconds": round(time.perf_counter() - t0, 4),
        }

    # Retain raw stream payload immutably
    ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    raw_key = (
        f"{lake.zones['raw']}/source=stream_events/ingest_date={date_part}/"
        f"run_id={run_id}/{ts_slug}_{stream_file.name}"
    )
    lake.put_file(
        local_src=stream_file,
        key=raw_key,
        role=role,
        source="stream_events",
        run_id=run_id,
    )

    prior_offset = int(checkpoint.get("file_offsets", {}).get(file_checksum, 0)) if resume_from_checkpoint else 0
    seq_no = int(checkpoint.get("last_sequence_number", 0))
    watermark_str = ledger.get_watermark("stream_events")
    watermark_dt = _parse_iso_ts(watermark_str) if watermark_str else None
    max_event_dt = watermark_dt

    accepted_records: list[dict[str, Any]] = []
    new_event_tuples: list[tuple[str, str, str | None, str]] = []
    seen_event_ids = ledger.get_seen_event_ids("stream_events")
    quarantined_by_reason: dict[str, list[dict[str, Any]]] = {}
    input_count = 0
    dup_count = 0
    late_count = 0
    late_backfill = 0
    late_beyond = 0

    def _quarantine(reason: str, raw_line: str, line_no: int, parsed: dict[str, Any] | None = None) -> None:
        quarantined_by_reason.setdefault(reason, []).append(
            {
                "run_id": run_id,
                "source": "stream_events",
                "line_number": line_no,
                "reason": reason,
                "raw_record": raw_line[:1000],
                "event_id": parsed.get("event_id") if isinstance(parsed, dict) else None,
                "quarantined_at": datetime.now(timezone.utc).isoformat(),
            }
        )

    with stream_file.open("r", encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            if line_no <= prior_offset:
                continue
            input_count += 1
            seq_no += 1

            # Malformed JSON check
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError:
                _quarantine("MALFORMED_JSON", stripped, line_no)
                continue

            if not isinstance(obj, dict):
                _quarantine("MALFORMED_JSON", stripped, line_no)
                continue

            event_id = obj.get("event_id")
            if not isinstance(event_id, str) or not event_id.strip():
                _quarantine("MISSING_EVENT_ID", stripped, line_no, obj)
                continue
            event_id = event_id.strip()

            event_type = obj.get("event_type")
            if not isinstance(event_type, str) or event_type.strip().upper() not in allowed_types:
                _quarantine("UNKNOWN_EVENT_TYPE", stripped, line_no, obj)
                continue
            event_type = event_type.strip().upper()

            event_dt = _parse_iso_ts(obj.get("event_time"))
            if event_dt is None:
                _quarantine("INVALID_EVENT_TIME", stripped, line_no, obj)
                continue

            ingest_dt = _parse_iso_ts(obj.get("ingestion_time")) or datetime.now(timezone.utc)
            if "payload" not in obj or not isinstance(obj.get("payload"), dict):
                _quarantine("MISSING_OR_INVALID_PAYLOAD", stripped, line_no, obj)
                continue

            # Idempotency / duplicate event_id check against durable ledger snapshot
            if event_id in seen_event_ids:
                dup_count += 1
                continue
            seen_event_ids.add(event_id)
            new_event_tuples.append((event_id, run_id, event_dt.isoformat(), ingest_dt.isoformat()))

            # Late-event detection (against high-watermark OR arrival delay > 24h)
            effective_ref = max_event_dt if max_event_dt else ingest_dt
            lag_seconds = (ingest_dt - event_dt).total_seconds()
            is_late = False
            late_policy = "ON_TIME"
            if watermark_dt is not None and event_dt < watermark_dt:
                is_late = True
                if event_dt >= watermark_dt - timedelta(days=lookback_days):
                    late_policy = "BACKFILL_WITHIN_LOOKBACK"
                    late_backfill += 1
                else:
                    late_policy = "LATE_BEYOND_LOOKBACK"
                    late_beyond += 1
            elif lag_seconds > 86400:
                is_late = True
                if lag_seconds <= lookback_days * 86400:
                    late_policy = "BACKFILL_WITHIN_LOOKBACK"
                    late_backfill += 1
                else:
                    late_policy = "LATE_BEYOND_LOOKBACK"
                    late_beyond += 1
            if is_late:
                late_count += 1

            # Update running watermark only for on-time/newer events
            if max_event_dt is None or event_dt > max_event_dt:
                max_event_dt = event_dt

            enriched = {
                "event_id": event_id,
                "event_type": event_type,
                "event_time": event_dt.isoformat(),
                "ingestion_time": ingest_dt.isoformat(),
                "event_date": event_dt.strftime("%Y-%m-%d"),
                "ingest_lag_seconds": round(max(0.0, lag_seconds), 2),
                "is_late_event": is_late,
                "late_policy": late_policy,
                "shard_id": checkpoint.get("shard_id", "shardId-000000000000"),
                "sequence_number": f"{seq_no:020d}",
                "run_id": run_id,
                "payload_json": json.dumps(obj["payload"]),
                "payload_order_id": obj["payload"].get("order_id"),
                "payload_product_id": obj["payload"].get("product_id"),
                "payload_amount": obj["payload"].get("amount"),
                "payload_channel": obj["payload"].get("channel"),
                "payload_city": obj["payload"].get("city"),
                "payload_stock_change": obj["payload"].get("stock_change"),
                "payload_delivery_status": obj["payload"].get("delivery_status"),
            }
            accepted_records.append(enriched)

    # Atomically commit all newly accepted event IDs to the durable ledger
    ledger.register_events_batch("stream_events", new_event_tuples)

    # Persist quarantined stream records partitioned by reason
    reason_counts: dict[str, int] = {}
    for reason, items in quarantined_by_reason.items():
        reason_counts[reason] = len(items)
        q_key = (
            f"{lake.zones['quarantine']}/source=stream_events/ingest_date={date_part}/"
            f"reason={reason}/{run_id}_rejected.jsonl"
        )
        payload_bytes = ("\n".join(json.dumps(x) for x in items) + "\n").encode("utf-8")
        lake.put_bytes(payload_bytes, key=q_key, role=role, source="stream_events", run_id=run_id)

    # Persist validated staging JSONL for Member 3 ETL consumption
    staging_key = (
        f"{lake.zones['metadata']}/stream_staging/ingest_date={date_part}/{run_id}_validated.jsonl"
    )
    if accepted_records:
        staged_bytes = ("\n".join(json.dumps(r) for r in accepted_records) + "\n").encode("utf-8")
        lake.put_bytes(staged_bytes, key=staging_key, role=role, source="stream_events", run_id=run_id)

    if max_event_dt is not None:
        new_wm = ledger.update_watermark("stream_events", max_event_dt.isoformat(), run_id)
    else:
        new_wm = watermark_str

    # Durable checkpoint advance
    total_lines_seen = prior_offset + input_count
    checkpoint["last_sequence_number"] = seq_no
    checkpoint["last_run_id"] = run_id
    checkpoint["last_watermark"] = new_wm
    checkpoint["updated_at"] = datetime.now(timezone.utc).isoformat()
    checkpoint.setdefault("file_offsets", {})[file_checksum] = total_lines_seen
    _save_checkpoint(ckpt_path, checkpoint)

    ledger.record_file(
        source="stream_events",
        file_name=stream_file.name,
        sha256=file_checksum,
        raw_key=raw_key,
        run_id=run_id,
        row_count=input_count,
        status="LANDED",
        schema_status="CONFORMANT",
        is_duplicate_delivery=False,
        metadata={
            "accepted": len(accepted_records),
            "duplicates": dup_count,
            "quarantined": sum(reason_counts.values()),
            "late_events": late_count,
            "staging_key": staging_key if accepted_records else None,
        },
    )

    elapsed = round(time.perf_counter() - t0, 4)
    return {
        "run_id": run_id,
        "file_name": stream_file.name,
        "sha256": file_checksum,
        "status": "LANDED",
        "is_duplicate_delivery": False,
        "raw_key": raw_key,
        "staging_key": staging_key if accepted_records else None,
        "input_records": input_count,
        "accepted_records": len(accepted_records),
        "duplicate_records": dup_count,
        "quarantined_records": sum(reason_counts.values()),
        "quarantine_reasons": reason_counts,
        "late_events": late_count,
        "late_backfill_eligible": late_backfill,
        "late_beyond_lookback": late_beyond,
        "high_watermark": new_wm,
        "checkpoint": checkpoint,
        "duration_seconds": elapsed,
    }
