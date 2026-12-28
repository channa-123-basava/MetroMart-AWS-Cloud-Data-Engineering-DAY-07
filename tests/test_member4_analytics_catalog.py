"""Unit tests for Member 4: Glue Catalog, Athena SQL queries, CloudWatch alarms, dashboard."""

from __future__ import annotations

from pathlib import Path

from src.analytics.athena_queries import run_athena_queries
from src.analytics.glue_catalog import register_glue_catalog
from src.analytics.monitoring import evaluate_cloudwatch_alarms
from src.analytics.report_generator import generate_analytics_artifacts
from src.etl.transformer import run_local_etl
from src.ingestion.batch_ingestion import ingest_batch_files
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.stream_ingestion import ingest_stream_events
from src.storage.data_lake import LocalS3Lake


def test_catalog_queries_monitoring_and_dashboard(
    tmp_lake: LocalS3Lake, small_incoming: Path, tmp_cfg: dict, tmp_path: Path
) -> None:
    ledger = IngestionLedger(tmp_lake.root / "metadata" / "ingestion_ledger.db")
    ingest_batch_files(tmp_lake, small_incoming, run_id="m4_r1", ledger=ledger)
    ingest_stream_events(tmp_lake, small_incoming / "stream_events.json", run_id="m4_r1", ledger=ledger)
    dq = run_local_etl(tmp_lake, run_id="m4_r1", ledger=ledger, config=tmp_cfg)

    cat = register_glue_catalog(tmp_lake, run_id="m4_r1", config=tmp_cfg)
    assert cat["registered_count"] == 6
    assert cat["tables"]["customer_master"]["pii_plaintext_email_exposed"] is False

    analytics = run_athena_queries(tmp_lake, run_id="m4_r1")
    assert analytics["query_count"] == 7
    assert analytics["kpis"]["customer_plaintext_email_present"] is False
    assert analytics["kpis"]["unique_orders"] > 0
    assert all(q["pii_check_passed"] for q in analytics["queries"].values())

    cw = evaluate_cloudwatch_alarms(tmp_lake, "m4_r1", dq, ingestion_latency_seconds=1.2, config=tmp_cfg)
    assert cw["metrics"]["SuccessfulRunPercentage"] == 100.0
    assert len(cw["alarms"]) == 4

    artifacts = generate_analytics_artifacts(analytics, dq, cw, tmp_path / "reports")
    for p in artifacts.values():
        assert Path(p).exists()
        assert Path(p).stat().st_size > 0
