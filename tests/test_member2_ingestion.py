"""Unit tests for Member 2: Synthetic generation, batch/stream ingestion, dedup, quarantine, schema drift."""

from __future__ import annotations

import json
from pathlib import Path

from src.ingestion.batch_ingestion import ingest_batch_files
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.stream_ingestion import ingest_stream_events
from src.storage.data_lake import LocalS3Lake


def test_batch_ingestion_lands_all_five_sources_and_skips_exact_replay(
    tmp_lake: LocalS3Lake, small_incoming: Path
) -> None:
    ledger = IngestionLedger(tmp_lake.root / "metadata" / "ingestion_ledger.db")
    r1 = ingest_batch_files(tmp_lake, small_incoming, run_id="run_1", ledger=ledger)
    assert r1["landed_files"] == 5
    assert r1["duplicate_files"] == 0
    assert r1["quarantined_files"] == 0

    # Exact replay must be detected by SHA-256 checksum
    r2 = ingest_batch_files(tmp_lake, small_incoming, run_id="run_2", ledger=ledger)
    assert r2["landed_files"] == 0
    assert r2["duplicate_files"] == 5


def test_batch_ingestion_quarantines_schema_drift(tmp_lake: LocalS3Lake, tmp_path: Path) -> None:
    bad_dir = tmp_path / "drift_incoming"
    bad_dir.mkdir()
    # Rename unit_price -> price_amt (breaking drift)
    (bad_dir / "orders_batch.csv").write_text(
        "order_id,customer_id,product_id,channel,order_timestamp,quantity,price_amt,discount,order_status\n"
        "ORD-1,CUST-1,PROD-1,WEB,2026-12-20T10:00:00Z,1,100.0,0.0,DELIVERED\n",
        encoding="utf-8",
    )
    ledger = IngestionLedger(tmp_lake.root / "metadata" / "ingestion_ledger.db")
    res = ingest_batch_files(
        tmp_lake, bad_dir, run_id="drift_run", ledger=ledger, sources={"orders": "orders_batch.csv"}
    )
    assert res["quarantined_files"] == 1
    assert res["sources"]["orders"]["status"] == "QUARANTINED_SCHEMA_DRIFT"
    q_files = list((tmp_lake.root / "quarantine" / "source=orders").rglob("*orders_batch.csv"))
    assert len(q_files) == 1


def test_stream_ingestion_quarantines_bad_json_and_deduplicates_events(
    tmp_lake: LocalS3Lake, small_incoming: Path
) -> None:
    ledger = IngestionLedger(tmp_lake.root / "metadata" / "ingestion_ledger.db")
    res = ingest_stream_events(tmp_lake, small_incoming / "stream_events.json", run_id="s1", ledger=ledger)
    assert res["accepted_records"] > 0
    assert res["duplicate_records"] > 0
    assert res["quarantined_records"] >= 7  # 3 malformed + 4 invalid fields
    assert res["late_events"] > 0
    assert res["input_records"] == res["accepted_records"] + res["duplicate_records"] + res["quarantined_records"]

    ckpt_path = tmp_lake.root / "checkpoints" / "stream_events_checkpoint.json"
    assert ckpt_path.exists()
    ckpt = json.loads(ckpt_path.read_text(encoding="utf-8"))
    assert ckpt["last_sequence_number"] == res["input_records"]
