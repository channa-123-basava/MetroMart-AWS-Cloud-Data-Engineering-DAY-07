"""Runs Members 1-4 end-to-end locally and exports lightweight evidence artifacts."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from src.analytics.athena_queries import run_athena_queries
from src.analytics.glue_catalog import register_glue_catalog
from src.analytics.monitoring import evaluate_cloudwatch_alarms
from src.analytics.report_generator import generate_analytics_artifacts
from src.common.aws_check import check_aws_readiness
from src.common.config import load_pipeline_config, resolve_repo_path
from src.etl.transformer import run_local_etl
from src.ingestion.batch_ingestion import ingest_batch_files
from src.ingestion.data_generator import generate_synthetic_dataset
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.stream_ingestion import ingest_stream_events
from src.storage.data_lake import LocalS3Lake
from src.storage.security_audit import run_security_audit


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Execute MetroMart Members 1-4 pipeline locally")
    parser.add_argument("--fresh", action="store_true", help="Reset local data_lake and incoming_data first")
    parser.add_argument("--export-evidence", action="store_true", help="Write evidence artifacts under docs/evidence/member1..4")
    parser.add_argument("--run-id", default=None, help="Optional explicit run ID")
    args = parser.parse_args()

    cfg = load_pipeline_config()
    lake_root = resolve_repo_path(cfg["storage"]["local_root"])
    incoming_root = resolve_repo_path(cfg["storage"]["incoming_root"])

    if args.fresh:
        if lake_root.exists():
            shutil.rmtree(lake_root)
        if incoming_root.exists():
            shutil.rmtree(incoming_root)

    run_id = args.run_id or f"m1to4_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    print(f"=== MetroMart Day 07 (Members 1-4) Run: {run_id} ===")
    aws_info = check_aws_readiness()
    print(f"[AWS Check] mode={aws_info['mode']} authenticated={aws_info['authenticated']}")

    # Member 1: Storage & Security Foundation
    lake = LocalS3Lake(root=lake_root, config=cfg)
    sec_audit = run_security_audit(lake)
    print(f"[Member 1] Security audit status={sec_audit['status']} zones={list(lake.zones.keys())}")
    if sec_audit["status"] != "PASS":
        raise RuntimeError("Member 1 security audit failed!")

    # Member 2: Synthetic Data + Batch & Streaming Ingestion
    gen_info = generate_synthetic_dataset(output_dir=incoming_root, config=cfg, include_imperfections=True)
    print(f"[Member 2] Generated synthetic dataset: {gen_info['row_counts']}")

    ledger = IngestionLedger(lake.root / lake.zones["metadata"] / "ingestion_ledger.db")
    batch_res = ingest_batch_files(
        lake=lake, incoming_dir=incoming_root, run_id=run_id, ledger=ledger, ingest_date=ingest_date
    )
    stream_res = ingest_stream_events(
        lake=lake,
        stream_file=incoming_root / "stream_events.json",
        run_id=run_id,
        ledger=ledger,
        ingest_date=ingest_date,
        lookback_days=int(cfg["dataset"]["late_event_lookback_days"]),
    )
    print(
        f"[Member 2] Batch landed={batch_res['landed_files']} dup={batch_res['duplicate_files']} "
        f"quarantined={batch_res['quarantined_files']} | Stream accepted={stream_res['accepted_records']} "
        f"dup={stream_res['duplicate_records']} quarantined={stream_res['quarantined_records']} "
        f"late={stream_res['late_events']}"
    )

    # Member 3: ETL & Data Quality -> Snappy Parquet
    dq_report = run_local_etl(lake=lake, run_id=run_id, ledger=ledger, config=cfg, ingest_date=ingest_date)
    print(
        f"[Member 3] ETL input={dq_report['totals']['input_records']} "
        f"accepted={dq_report['totals']['accepted_records']} "
        f"rejected={dq_report['totals']['rejected_records']} "
        f"duplicates={dq_report['totals']['duplicate_records']} "
        f"reconciled={dq_report['totals']['all_reconciled']}"
    )

    # Member 4: Glue Catalog, Athena SQL, CloudWatch Metrics, Dashboard & Charts
    catalog = register_glue_catalog(lake=lake, run_id=run_id, config=cfg)
    analytics = run_athena_queries(lake=lake, run_id=run_id)
    total_ingest_latency = batch_res["duration_seconds"] + stream_res["duration_seconds"]
    cw_metrics = evaluate_cloudwatch_alarms(
        lake=lake,
        run_id=run_id,
        dq_report=dq_report,
        ingestion_latency_seconds=total_ingest_latency,
        freshness_lag_minutes=0.0,
        run_success=True,
        config=cfg,
    )
    report_dir = lake.root / lake.zones["analytics"] / "reports"
    artifacts = generate_analytics_artifacts(analytics, dq_report, cw_metrics, report_dir)
    print(
        f"[Member 4] Catalog tables={catalog['registered_count']}/{catalog['table_count']} | "
        f"Queries={analytics['query_count']} | Orders={analytics['kpis']['unique_orders']:,} | "
        f"NetSales=INR {analytics['kpis']['total_net_sales']:,.2f} | "
        f"EmailExposed={analytics['kpis']['customer_plaintext_email_present']}"
    )

    if args.export_evidence:
        ev = REPO_ROOT / "docs" / "evidence"
        _write_json(ev / "member1" / "aws_readiness.json", aws_info)
        _write_json(ev / "member1" / "security_audit.json", sec_audit)
        _write_json(ev / "member1" / "zone_summary.json", lake.zone_summary())

        _write_json(ev / "member2" / "dataset_generation_summary.json", gen_info)
        _write_json(ev / "member2" / "batch_ingestion_result.json", batch_res)
        _write_json(ev / "member2" / "stream_ingestion_result.json", stream_res)
        ledger_sum = ledger.export_summary()
        ledger_sum["entries"] = ledger_sum["entries"][:20]
        _write_json(ev / "member2" / "ledger_summary.json", ledger_sum)

        _write_json(ev / "member3" / "dq_report.json", dq_report)
        pq_inv = {
            t: {
                "status": info["status"],
                "partition_keys": info["partition_keys"],
                "partition_count": info.get("partition_count", 0),
                "parquet_files": info["parquet_files"],
                "row_count": info["row_count"],
                "total_bytes": info["total_bytes"],
                "pii_plaintext_email_exposed": info.get("pii_plaintext_email_exposed", False),
            }
            for t, info in catalog["tables"].items()
        }
        _write_json(ev / "member3" / "parquet_inventory.json", pq_inv)

        _write_json(ev / "member4" / "glue_catalog.json", catalog)
        _write_json(ev / "member4" / "analytics_summary.json", analytics)
        _write_json(ev / "member4" / "cloudwatch_metrics.json", cw_metrics)
        # Copy query CSVs, markdown report, HTML dashboard, and real PNG charts
        m4_ev = ev / "member4"
        (m4_ev / "queries").mkdir(parents=True, exist_ok=True)
        for qname, qinfo in analytics["queries"].items():
            shutil.copy2(qinfo["csv_path"], m4_ev / "queries" / f"{qname}.csv")
        shutil.copy2(artifacts["markdown_report"], m4_ev / "analytics_report.md")
        shutil.copy2(artifacts["html_dashboard"], m4_ev / "dashboard.html")
        (m4_ev / "charts").mkdir(parents=True, exist_ok=True)
        for chart_key in ("chart_daily_sales", "chart_top_products", "chart_reconciliation", "chart_data_quality"):
            src = Path(artifacts[chart_key])
            shutil.copy2(src, m4_ev / "charts" / src.name)
        print(f"[Evidence] Exported Member 1-4 evidence to {ev}")


if __name__ == "__main__":
    main()
