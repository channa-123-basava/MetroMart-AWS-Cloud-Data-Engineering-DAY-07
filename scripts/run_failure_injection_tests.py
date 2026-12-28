"""Member 5: Executes ALL 6 mandatory failure-injection tests against isolated lakes and saves real evidence."""

from __future__ import annotations

import json
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from src.common.config import load_pipeline_config
from src.ingestion.batch_ingestion import ingest_batch_files
from src.ingestion.data_generator import generate_synthetic_dataset
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.stream_ingestion import ingest_stream_events
from src.orchestration.state_machine import MetroMartPipelineOrchestrator
from src.storage.data_lake import LocalS3Lake
from src.storage.iam_simulator import PermissionDeniedError

TEST_SCALE = {
    "orders": 300,
    "payments": 290,
    "inventory_events": 120,
    "delivery_events": 240,
    "customers": 50,
    "products": 12,
    "stream_events": 200,
}


def _setup_isolated(base: Path, name: str, cfg: dict[str, Any], include_imperfections: bool = True) -> tuple[LocalS3Lake, Path]:
    lake_dir = base / name / "data_lake"
    inc_dir = base / name / "incoming"
    lake = LocalS3Lake(root=lake_dir, config=cfg)
    generate_synthetic_dataset(
        output_dir=inc_dir,
        config=cfg,
        include_imperfections=include_imperfections,
        scale_override=TEST_SCALE,
    )
    return lake, inc_dir


def test_01_duplicate_delivery(base: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    lake, inc = _setup_isolated(base, "t01_duplicate", cfg)
    orch = MetroMartPipelineOrchestrator(lake=lake, config=cfg)

    r1 = orch.run(incoming_dir=inc, run_id="fi01_run1")
    r2 = orch.run(incoming_dir=inc, run_id="fi01_run2")

    k1 = r1["stage_outputs_summary"]["kpis"]
    k2 = r2["stage_outputs_summary"]["kpis"]
    passed = (
        r1["overall_status"] == "SUCCEEDED"
        and r2["overall_status"] == "SUCCEEDED"
        and r2["stage_outputs_summary"]["batch_duplicates"] == 5
        and r2["stage_outputs_summary"]["stream_accepted"] == 0
        and k1["unique_orders"] == k2["unique_orders"]
        and k1["total_net_sales"] == k2["total_net_sales"]
        and k1["stream_events_curated"] == k2["stream_events_curated"]
    )
    return {
        "test_id": "FI-01",
        "name": "Duplicate Delivery",
        "passed": passed,
        "evidence": {
            "run1_status": r1["overall_status"],
            "run2_status": r2["overall_status"],
            "run2_batch_duplicate_files": r2["stage_outputs_summary"]["batch_duplicates"],
            "run2_stream_accepted": r2["stage_outputs_summary"]["stream_accepted"],
            "run1_unique_orders": k1["unique_orders"],
            "run2_unique_orders": k2["unique_orders"],
            "run1_net_sales": k1["total_net_sales"],
            "run2_net_sales": k2["total_net_sales"],
            "run1_stream_events": k1["stream_events_curated"],
            "run2_stream_events": k2["stream_events_curated"],
        },
    }


def test_02_late_arriving_event(base: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    lake, inc = _setup_isolated(base, "t02_late_event", cfg, include_imperfections=False)
    orch = MetroMartPipelineOrchestrator(lake=lake, config=cfg)
    r1 = orch.run(incoming_dir=inc, run_id="fi02_initial")

    ledger = IngestionLedger(lake.root / "metadata" / "ingestion_ledger.db")
    wm_before = ledger.get_watermark("stream_events")
    wm_dt = datetime.fromisoformat(wm_before)

    # Inject 1 event inside 7-day lookback (3 days late) and 1 beyond lookback (12 days late)
    late_in = wm_dt - timedelta(days=3)
    late_out = wm_dt - timedelta(days=12)
    late_file = base / "t02_late_event" / "late_events.json"
    late_lines = [
        json.dumps(
            {
                "event_id": "EVT-LATE-IN-LOOKBACK-001",
                "event_type": "ORDER_CREATED",
                "event_time": late_in.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ingestion_time": (wm_dt + timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {"order_id": "ORD-LATE-001", "amount": 999.0, "channel": "WEB", "city": "Bengaluru"},
            }
        ),
        json.dumps(
            {
                "event_id": "EVT-LATE-BEYOND-002",
                "event_type": "PAYMENT_CAPTURED",
                "event_time": late_out.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ingestion_time": (wm_dt + timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payload": {"order_id": "ORD-LATE-002", "amount": 550.0, "channel": "MOBILE_APP", "city": "Mumbai"},
            }
        ),
    ]
    late_file.write_text("\n".join(late_lines) + "\n", encoding="utf-8")

    s_res = ingest_stream_events(
        lake=lake,
        stream_file=late_file,
        run_id="fi02_late_ingest",
        ledger=ledger,
        lookback_days=7,
    )
    wm_after = ledger.get_watermark("stream_events")
    # Trigger incremental ETL via Member 3 to confirm historical partition backfill works
    from src.etl.transformer import run_local_etl

    dq = run_local_etl(lake=lake, run_id="fi02_late_ingest", ledger=ledger, config=cfg)

    passed = (
        r1["overall_status"] == "SUCCEEDED"
        and s_res["late_events"] == 2
        and s_res["late_backfill_eligible"] == 1
        and s_res["late_beyond_lookback"] == 1
        and wm_after == wm_before
        and len(dq["sources"]["stream_events"]["affected_partitions"]) == 2
    )
    return {
        "test_id": "FI-02",
        "name": "Late-Arriving Event",
        "passed": passed,
        "evidence": {
            "watermark_before": wm_before,
            "watermark_after": wm_after,
            "watermark_preserved_no_regression": wm_after == wm_before,
            "late_events_detected": s_res["late_events"],
            "backfill_within_lookback": s_res["late_backfill_eligible"],
            "beyond_lookback": s_res["late_beyond_lookback"],
            "affected_historical_partitions": dq["sources"]["stream_events"]["affected_partitions"],
        },
    }


def test_03_schema_drift(base: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    lake, _ = _setup_isolated(base, "t03_drift", cfg)
    ledger = IngestionLedger(lake.root / "metadata" / "ingestion_ledger.db")

    # Part A: Breaking drift (unit_price renamed to price_amt, quantity type changed to text)
    break_dir = base / "t03_drift" / "breaking"
    break_dir.mkdir(parents=True, exist_ok=True)
    (break_dir / "orders_batch.csv").write_text(
        "order_id,customer_id,product_id,channel,order_timestamp,quantity,price_amt,discount,order_status\n"
        "ORD-DRIFT-1,CUST-1,PROD-1,WEB,2026-12-20T10:00:00Z,abc,100.00,0.00,DELIVERED\n",
        encoding="utf-8",
    )
    res_break = ingest_batch_files(
        lake=lake, incoming_dir=break_dir, run_id="fi03_breaking", ledger=ledger, sources={"orders": "orders_batch.csv"}
    )

    # Part B: Backward-compatible additive columns (optional promo_code + new undeclared campaign_tag)
    compat_dir = base / "t03_drift" / "compatible"
    compat_dir.mkdir(parents=True, exist_ok=True)
    (compat_dir / "orders_batch.csv").write_text(
        "order_id,customer_id,product_id,channel,order_timestamp,quantity,unit_price,discount,order_status,promo_code,campaign_tag\n"
        "ORD-EVO-1,CUST-1,PROD-1,WEB,2026-12-20T10:00:00Z,2,150.00,10.00,DELIVERED,SAVE10,WINTER_SALE\n",
        encoding="utf-8",
    )
    res_compat = ingest_batch_files(
        lake=lake, incoming_dir=compat_dir, run_id="fi03_additive", ledger=ledger, sources={"orders": "orders_batch.csv"}
    )
    q_files = list((lake.root / "quarantine" / "source=orders").rglob("*orders_batch.csv"))

    passed = (
        res_break["quarantined_files"] == 1
        and res_break["sources"]["orders"]["status"] == "QUARANTINED_SCHEMA_DRIFT"
        and len(q_files) == 1
        and res_compat["landed_files"] == 1
        and res_compat["sources"]["orders"]["schema_check"]["status"] == "BACKWARD_COMPATIBLE_ADDITION"
    )
    return {
        "test_id": "FI-03",
        "name": "Schema Drift & Evolution",
        "passed": passed,
        "evidence": {
            "breaking_drift_status": res_break["sources"]["orders"]["status"],
            "breaking_missing_required": res_break["sources"]["orders"]["schema_check"]["missing_required"],
            "breaking_unexpected_columns": res_break["sources"]["orders"]["schema_check"]["unexpected_columns"],
            "quarantined_file_count": len(q_files),
            "additive_column_status": res_compat["sources"]["orders"]["schema_check"]["status"],
            "additive_optional_columns": res_compat["sources"]["orders"]["schema_check"]["additive_optional"],
            "additive_new_columns_accepted": res_compat["sources"]["orders"]["schema_check"]["unexpected_columns"],
        },
    }


def test_04_partial_failure_and_recovery(base: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    # Clean baseline for comparison
    base_lake, base_inc = _setup_isolated(base, "t04_baseline", cfg)
    base_rep = MetroMartPipelineOrchestrator(lake=base_lake, config=cfg).run(incoming_dir=base_inc, run_id="fi04_baseline")

    # Faulty run: fail AFTER raw landing, BEFORE curated output
    rec_lake, rec_inc = _setup_isolated(base, "t04_recovery", cfg)
    orch = MetroMartPipelineOrchestrator(lake=rec_lake, config=cfg)

    failed_rep = orch.run(incoming_dir=rec_inc, run_id="fi04_rec_run", fail_at_stage="etl_transform")
    raw_count_after_fail = len(list((rec_lake.root / "raw").rglob("*.*")))
    curated_count_after_fail = len(list((rec_lake.root / "curated").rglob("*.parquet")))

    # Safe resume from failed stage
    recovered_rep = orch.run(incoming_dir=rec_inc, run_id="fi04_rec_run", resume=True)

    bk = base_rep["stage_outputs_summary"]["kpis"]
    rk = recovered_rep["stage_outputs_summary"]["kpis"]
    passed = (
        failed_rep["overall_status"] == "FAILED"
        and failed_rep["failed_stage"] == "etl_transform"
        and raw_count_after_fail >= 6
        and curated_count_after_fail == 0
        and recovered_rep["overall_status"] == "RECOVERED_SUCCEEDED"
        and bk["unique_orders"] == rk["unique_orders"]
        and bk["total_net_sales"] == rk["total_net_sales"]
    )
    return {
        "test_id": "FI-04",
        "name": "Partial Failure and Recovery",
        "passed": passed,
        "evidence": {
            "initial_run_status": failed_rep["overall_status"],
            "failed_stage": failed_rep["failed_stage"],
            "raw_files_preserved_after_failure": raw_count_after_fail,
            "curated_parquet_after_failure": curated_count_after_fail,
            "recovered_run_status": recovered_rep["overall_status"],
            "baseline_unique_orders": bk["unique_orders"],
            "recovered_unique_orders": rk["unique_orders"],
            "baseline_net_sales": bk["total_net_sales"],
            "recovered_net_sales": rk["total_net_sales"],
            "exact_totals_match": bk["total_net_sales"] == rk["total_net_sales"],
        },
    }


def test_05_permission_denial(base: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    lake = LocalS3Lake(root=base / "t05_iam" / "data_lake", config=cfg)
    raw_key = "raw/source=orders/ingest_date=2026-12-27/sample.csv"
    cur_key = "curated/orders/order_date=2026-12-27/part-00000.parquet"
    lake.put_bytes(b"order_id\nORD-1\n", key=raw_key, role="ingestion", source="orders", run_id="fi05")
    lake.put_bytes(b"PAR1_SAMPLE", key=cur_key, role="transformation", source="orders", run_id="fi05")

    attempts = {}
    for label, action, key in [
        ("analytics_write_raw", "put", "raw/source=orders/ingest_date=2026-12-27/unauthorized.csv"),
        ("analytics_delete_raw", "delete", raw_key),
        ("analytics_write_curated", "put", "curated/orders/order_date=2026-12-27/tamper.parquet"),
        ("analytics_read_raw", "get", raw_key),
        ("analytics_read_curated", "get", cur_key),
    ]:
        try:
            if action == "put":
                lake.put_bytes(b"x", key=key, role="analytics_readonly")
            elif action == "delete":
                lake.delete_object(key=key, role="analytics_readonly")
            else:
                lake.get_bytes(key=key, role="analytics_readonly")
            attempts[label] = {"allowed": True, "error": None}
        except PermissionDeniedError as exc:
            attempts[label] = {"allowed": False, "error": str(exc)}

    passed = (
        not attempts["analytics_write_raw"]["allowed"]
        and not attempts["analytics_delete_raw"]["allowed"]
        and not attempts["analytics_write_curated"]["allowed"]
        and not attempts["analytics_read_raw"]["allowed"]
        and attempts["analytics_read_curated"]["allowed"]
    )
    return {
        "test_id": "FI-05",
        "name": "Permission Denial",
        "passed": passed,
        "evidence": attempts,
    }


def test_06_bad_records(base: Path, cfg: dict[str, Any]) -> dict[str, Any]:
    lake, inc = _setup_isolated(base, "t06_bad_records", cfg, include_imperfections=False)
    # Overwrite orders_batch.csv with known valid + bad rows
    orders_p = inc / "orders_batch.csv"
    orders_p.write_text(
        "order_id,customer_id,product_id,channel,order_timestamp,quantity,unit_price,discount,order_status\n"
        "ORD-GOOD-1,CUST-00001,PROD-0001,web,2026-12-20T10:00:00Z,2,500.00,50.00,delivered\n"
        ",CUST-00001,PROD-0001,WEB,2026-12-20T10:00:00Z,1,100.00,0.00,PLACED\n"
        "ORD-BAD-DATE,CUST-00001,PROD-0001,WEB,not-a-date,1,100.00,0.00,PLACED\n"
        "ORD-BAD-QTY,CUST-00001,PROD-0001,WEB,2026-12-20T10:00:00Z,-5,100.00,0.00,PLACED\n"
        "ORD-BAD-PRICE,CUST-00001,PROD-0001,WEB,2026-12-20T10:00:00Z,1,-100.00,0.00,PLACED\n"
        "ORD-BAD-DISC,CUST-00001,PROD-0001,WEB,2026-12-20T10:00:00Z,1,100.00,250.00,PLACED\n",
        encoding="utf-8",
    )
    # Overwrite stream_events.json with valid + malformed + invalid events
    stream_p = inc / "stream_events.json"
    stream_p.write_text(
        "\n".join(
            [
                json.dumps({"event_id": "EVT-OK-1", "event_type": "ORDER_CREATED", "event_time": "2026-12-20T10:00:00Z", "ingestion_time": "2026-12-20T10:00:05Z", "payload": {"order_id": "ORD-GOOD-1", "amount": 950.0}}),
                "{corrupt_json_line",
                json.dumps({"event_id": "", "event_type": "ORDER_CREATED", "event_time": "2026-12-20T10:00:00Z", "ingestion_time": "2026-12-20T10:00:05Z", "payload": {}}),
                json.dumps({"event_id": "EVT-BAD-TS", "event_type": "ORDER_CREATED", "event_time": "BAD_DATE", "ingestion_time": "2026-12-20T10:00:05Z", "payload": {}}),
                json.dumps({"event_id": "EVT-BAD-TYPE", "event_type": "TELEPORTED", "event_time": "2026-12-20T10:00:00Z", "ingestion_time": "2026-12-20T10:00:05Z", "payload": {}}),
            ]
        ) + "\n",
        encoding="utf-8",
    )

    orch = MetroMartPipelineOrchestrator(lake=lake, config=cfg)
    rep = orch.run(incoming_dir=inc, run_id="fi06_bad_records")
    dq = json.loads((lake.root / "metadata" / "quality_reports" / "fi06_bad_records_dq_report.json").read_text(encoding="utf-8"))
    order_dq = dq["sources"]["orders"]
    stream_dq = dq["sources"]["stream_events"]

    # Confirm valid order landed with exact net_amount=950.00
    pq_file = next((lake.root / "curated" / "orders").rglob("*.parquet"))
    odf = pq.read_table(pq_file).to_pandas()

    passed = (
        rep["overall_status"] == "SUCCEEDED"
        and order_dq["input_records"] == 6
        and order_dq["accepted_records"] == 1
        and order_dq["rejected_records"] == 5
        and order_dq["reconciled"] is True
        and stream_dq["input_records"] == 5
        and stream_dq["accepted_records"] == 1
        and stream_dq["rejected_records"] == 4
        and len(odf) == 1
        and float(odf.loc[0, "net_amount"]) == 950.0
    )
    return {
        "test_id": "FI-06",
        "name": "Bad Records Quarantine",
        "passed": passed,
        "evidence": {
            "pipeline_status": rep["overall_status"],
            "orders_dq": order_dq,
            "stream_dq": stream_dq,
            "curated_valid_order_count": len(odf),
            "curated_valid_order_net_amount": float(odf.loc[0, "net_amount"]) if len(odf) else None,
        },
    }


def run_all_failure_injection_tests(export_dir: Path | None = None) -> dict[str, Any]:
    cfg = load_pipeline_config()
    with tempfile.TemporaryDirectory(prefix="metromart_fi_") as tmp:
        base = Path(tmp)
        results = [
            test_01_duplicate_delivery(base, cfg),
            test_02_late_arriving_event(base, cfg),
            test_03_schema_drift(base, cfg),
            test_04_partial_failure_and_recovery(base, cfg),
            test_05_permission_denial(base, cfg),
            test_06_bad_records(base, cfg),
        ]

    summary = {
        "executed_at": datetime.now(timezone.utc).isoformat(),
        "total_tests": len(results),
        "passed_tests": sum(1 for r in results if r["passed"]),
        "failed_tests": sum(1 for r in results if not r["passed"]),
        "all_passed": all(r["passed"] for r in results),
        "results": results,
    }

    if export_dir:
        export_dir.mkdir(parents=True, exist_ok=True)
        (export_dir / "failure_injection_results.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
        slugs = [
            "failure_injection_01_duplicate_delivery.json",
            "failure_injection_02_late_event.json",
            "failure_injection_03_schema_drift.json",
            "failure_injection_04_partial_failure_recovery.json",
            "failure_injection_05_permission_denial.json",
            "failure_injection_06_bad_records.json",
        ]
        for res, fname in zip(results, slugs):
            (export_dir / fname).write_text(json.dumps(res, indent=2, default=str), encoding="utf-8")

    return summary


def main() -> None:
    ev_dir = REPO_ROOT / "docs" / "evidence" / "member5"
    summary = run_all_failure_injection_tests(export_dir=ev_dir)
    for r in summary["results"]:
        status = "PASS" if r["passed"] else "FAIL"
        print(f"[{r['test_id']}] {r['name']}: {status}")
    print(f"Summary: {summary['passed_tests']}/{summary['total_tests']} passed (all_passed={summary['all_passed']})")
    if not summary["all_passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
