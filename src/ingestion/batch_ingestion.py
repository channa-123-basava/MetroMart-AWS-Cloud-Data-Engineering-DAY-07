"""Member 2: Batch CSV ingestion with immutable raw landing, checksum dedup, and schema-drift quarantine."""

from __future__ import annotations

import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.common.config import load_data_contracts
from src.ingestion.contracts import validate_csv_schema
from src.ingestion.ingestion_ledger import IngestionLedger
from src.storage.data_lake import LocalS3Lake, sha256_file

BATCH_SOURCE_FILES = {
    "orders": "orders_batch.csv",
    "payments": "payments_batch.csv",
    "inventory_events": "inventory_events.csv",
    "delivery_events": "delivery_events.csv",
    "customer_master": "customer_master.csv",
}


def _count_csv_and_header(path: Path) -> tuple[list[str], int]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader, [])
        row_count = sum(1 for _ in reader)
    return header, row_count


def ingest_batch_files(
    lake: LocalS3Lake,
    incoming_dir: Path,
    run_id: str,
    ledger: IngestionLedger | None = None,
    sources: dict[str, str] | None = None,
    ingest_date: str | None = None,
    contracts: dict[str, Any] | None = None,
    role: str = "ingestion",
) -> dict[str, Any]:
    """Lands batch CSV sources into raw/ (immutable), tracks checksums, quarantines schema drift."""
    t0 = time.perf_counter()
    ledger = ledger or IngestionLedger(lake.root / lake.zones["metadata"] / "ingestion_ledger.db")
    contract_data = contracts or load_data_contracts()
    src_map = sources or BATCH_SOURCE_FILES
    date_part = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    results: dict[str, Any] = {}
    total_rows = 0
    duplicate_files = 0
    quarantined_files = 0
    landed_files = 0

    for source_name, file_name in src_map.items():
        local_path = incoming_dir / file_name
        if not local_path.exists():
            raise FileNotFoundError(f"Expected batch source file missing: {local_path}")

        checksum = sha256_file(local_path)
        header, row_count = _count_csv_and_header(local_path)
        total_rows += row_count

        # 1. Duplicate delivery check via file SHA-256 identity
        if ledger.has_file_checksum(source_name, checksum):
            duplicate_files += 1
            ledger.record_file(
                source=source_name,
                file_name=file_name,
                sha256=checksum,
                raw_key=None,
                run_id=run_id,
                row_count=row_count,
                status="DUPLICATE_SKIPPED",
                schema_status="SKIPPED_DUPLICATE",
                is_duplicate_delivery=True,
                metadata={"note": "Identical SHA-256 checksum already landed/processed."},
            )
            results[source_name] = {
                "file_name": file_name,
                "sha256": checksum,
                "row_count": row_count,
                "status": "DUPLICATE_SKIPPED",
                "is_duplicate_delivery": True,
                "raw_key": None,
            }
            continue

        # 2. Data contract / schema drift validation
        schema_check = validate_csv_schema(source_name, header, contract_data)
        if not schema_check["compatible"]:
            quarantined_files += 1
            ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            q_key = (
                f"{lake.zones['quarantine']}/source={source_name}/ingest_date={date_part}/"
                f"reason=SCHEMA_DRIFT/{run_id}_{ts}_{file_name}"
            )
            lake.put_file(
                local_src=local_path,
                key=q_key,
                role=role,
                source=source_name,
                run_id=run_id,
                metadata={"schema_check": schema_check},
            )
            meta_key = (
                f"{lake.zones['quarantine']}/source={source_name}/ingest_date={date_part}/"
                f"reason=SCHEMA_DRIFT/{run_id}_{ts}_drift_report.json"
            )
            lake.put_bytes(
                json.dumps(schema_check, indent=2).encode("utf-8"),
                key=meta_key,
                role=role,
                source=source_name,
                run_id=run_id,
            )
            ledger.record_file(
                source=source_name,
                file_name=file_name,
                sha256=checksum,
                raw_key=q_key,
                run_id=run_id,
                row_count=row_count,
                status="QUARANTINED_SCHEMA_DRIFT",
                schema_status=schema_check["status"],
                is_duplicate_delivery=False,
                metadata=schema_check,
            )
            results[source_name] = {
                "file_name": file_name,
                "sha256": checksum,
                "row_count": row_count,
                "status": "QUARANTINED_SCHEMA_DRIFT",
                "is_duplicate_delivery": False,
                "quarantine_key": q_key,
                "schema_check": schema_check,
            }
            continue

        # 3. Immutable landing into raw zone (never overwrites existing arrivals)
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        raw_key = (
            f"{lake.zones['raw']}/source={source_name}/ingest_date={date_part}/"
            f"run_id={run_id}/{ts}_{file_name}"
        )
        manifest_entry = lake.put_file(
            local_src=local_path,
            key=raw_key,
            role=role,
            source=source_name,
            run_id=run_id,
            metadata={"row_count": row_count, "schema_check": schema_check},
        )
        ledger.record_file(
            source=source_name,
            file_name=file_name,
            sha256=checksum,
            raw_key=raw_key,
            run_id=run_id,
            row_count=row_count,
            status="LANDED",
            schema_status=schema_check["status"],
            is_duplicate_delivery=False,
            metadata={"size_bytes": manifest_entry["size_bytes"], "schema_check": schema_check},
        )
        landed_files += 1
        results[source_name] = {
            "file_name": file_name,
            "sha256": checksum,
            "row_count": row_count,
            "size_bytes": manifest_entry["size_bytes"],
            "status": "LANDED",
            "is_duplicate_delivery": False,
            "raw_key": raw_key,
            "schema_check": schema_check,
        }

    elapsed = round(time.perf_counter() - t0, 4)
    return {
        "run_id": run_id,
        "ingest_date": date_part,
        "duration_seconds": elapsed,
        "total_input_rows": total_rows,
        "landed_files": landed_files,
        "duplicate_files": duplicate_files,
        "quarantined_files": quarantined_files,
        "sources": results,
    }
