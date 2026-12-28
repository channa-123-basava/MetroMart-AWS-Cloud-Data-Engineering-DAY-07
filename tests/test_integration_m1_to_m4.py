"""End-to-end integration test across Members 1-4 including idempotent replay check."""

from __future__ import annotations

from pathlib import Path

from src.analytics.athena_queries import run_athena_queries
from src.analytics.glue_catalog import register_glue_catalog
from src.etl.transformer import run_local_etl
from src.ingestion.batch_ingestion import ingest_batch_files
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.stream_ingestion import ingest_stream_events
from src.storage.data_lake import LocalS3Lake
from src.storage.security_audit import run_security_audit


def test_members_1_to_4_end_to_end_and_replay_idempotency(
    tmp_lake: LocalS3Lake, small_incoming: Path, tmp_cfg: dict
) -> None:
    assert run_security_audit(tmp_lake)["status"] == "PASS"

    ledger = IngestionLedger(tmp_lake.root / "metadata" / "ingestion_ledger.db")
    # First run
    ingest_batch_files(tmp_lake, small_incoming, run_id="e2e_1", ledger=ledger)
    ingest_stream_events(tmp_lake, small_incoming / "stream_events.json", run_id="e2e_1", ledger=ledger)
    run_local_etl(tmp_lake, run_id="e2e_1", ledger=ledger, config=tmp_cfg)
    register_glue_catalog(tmp_lake, run_id="e2e_1", config=tmp_cfg)
    a1 = run_athena_queries(tmp_lake, run_id="e2e_1")

    # Second run replaying exact same source files
    b2 = ingest_batch_files(tmp_lake, small_incoming, run_id="e2e_2", ledger=ledger)
    s2 = ingest_stream_events(tmp_lake, small_incoming / "stream_events.json", run_id="e2e_2", ledger=ledger)
    run_local_etl(tmp_lake, run_id="e2e_2", ledger=ledger, config=tmp_cfg)
    a2 = run_athena_queries(tmp_lake, run_id="e2e_2")

    assert b2["duplicate_files"] == 5
    assert s2["is_duplicate_delivery"] is True
    assert a1["kpis"]["unique_orders"] == a2["kpis"]["unique_orders"]
    assert a1["kpis"]["total_net_sales"] == a2["kpis"]["total_net_sales"]
    assert a1["kpis"]["stream_events_curated"] == a2["kpis"]["stream_events_curated"]
