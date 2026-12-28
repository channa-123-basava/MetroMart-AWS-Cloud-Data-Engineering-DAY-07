"""Unit tests for Member 3: Transformations, dedup winner rule, PII masking, DQ reconciliation, Parquet."""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq

from src.etl.quality_checks import hash_email, mask_email, parse_mixed_timestamp
from src.etl.transformer import compact_curated_dataset, run_local_etl
from src.ingestion.batch_ingestion import ingest_batch_files
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.stream_ingestion import ingest_stream_events
from src.storage.data_lake import LocalS3Lake


def test_timestamp_parsing_and_email_masking() -> None:
    assert parse_mixed_timestamp("2026-12-20T10:15:30Z") is not None
    assert parse_mixed_timestamp("2026-12-20 10:15:30") is not None
    assert parse_mixed_timestamp("20/12/2026 10:15:30") is not None
    assert parse_mixed_timestamp("12-20-2026 10:15:30") is not None
    assert parse_mixed_timestamp("not-a-date") is None

    assert mask_email("alice@example.com") == "a***@example.com"
    assert len(hash_email("alice@example.com", "salt")) == 64


def test_etl_reconciles_counts_masks_pii_and_writes_parquet(
    tmp_lake: LocalS3Lake, small_incoming: Path, tmp_cfg: dict
) -> None:
    ledger = IngestionLedger(tmp_lake.root / "metadata" / "ingestion_ledger.db")
    ingest_batch_files(tmp_lake, small_incoming, run_id="r1", ledger=ledger)
    ingest_stream_events(tmp_lake, small_incoming / "stream_events.json", run_id="r1", ledger=ledger)

    dq = run_local_etl(tmp_lake, run_id="r1", ledger=ledger, config=tmp_cfg)
    assert dq["totals"]["all_reconciled"] is True
    assert dq["sources"]["orders"]["rejected_records"] > 0
    assert dq["sources"]["orders"]["duplicate_records"] > 0

    # Verify Parquet readability and math gross/net amounts
    order_pqs = list((tmp_lake.root / "curated" / "orders").rglob("*.parquet"))
    assert len(order_pqs) > 0
    odf = pq.read_table(order_pqs[0]).to_pandas()
    assert ((odf["gross_amount"] - odf["discount"] - odf["net_amount"]).abs() < 0.02).all()
    assert (odf["quantity"] > 0).all()

    # Verify customer plaintext email is NOT in curated Parquet
    cust_pq = tmp_lake.root / "curated" / "customer_master" / "part-00000.parquet"
    cdf = pq.read_table(cust_pq).to_pandas()
    assert "email" not in cdf.columns
    assert "email_masked" in cdf.columns
    assert "email_hash" in cdf.columns

    # Compaction helper works
    comp = compact_curated_dataset(tmp_lake, "orders")
    assert comp["files_after"] == comp["files_before"]


def test_deterministic_duplicate_winner_latest_timestamp_wins(
    tmp_lake: LocalS3Lake, tmp_path: Path, tmp_cfg: dict
) -> None:
    d = tmp_path / "dup_inc"
    d.mkdir()
    (d / "orders_batch.csv").write_text(
        "order_id,customer_id,product_id,channel,order_timestamp,quantity,unit_price,discount,order_status\n"
        "ORD-100,CUST-1,PROD-1,web,2026-12-20T09:00:00Z,2,100.00,10.00,PLACED\n"
        "ORD-100,CUST-1,PROD-1,Website,2026-12-20T12:00:00Z,2,100.00,10.00,DELIVERED\n",
        encoding="utf-8",
    )
    ledger = IngestionLedger(tmp_lake.root / "metadata" / "ingestion_ledger.db")
    ingest_batch_files(tmp_lake, d, run_id="dup_r1", ledger=ledger, sources={"orders": "orders_batch.csv"})
    dq = run_local_etl(tmp_lake, run_id="dup_r1", ledger=ledger, config=tmp_cfg)
    assert dq["sources"]["orders"]["accepted_records"] == 1
    assert dq["sources"]["orders"]["duplicate_records"] == 1

    pq_file = next((tmp_lake.root / "curated" / "orders").rglob("*.parquet"))
    df = pq.read_table(pq_file).to_pandas()
    assert len(df) == 1
    assert df.loc[0, "order_status"] == "DELIVERED"
    assert df.loc[0, "channel"] == "WEB"
    assert float(df.loc[0, "gross_amount"]) == 200.0
    assert float(df.loc[0, "net_amount"]) == 190.0
