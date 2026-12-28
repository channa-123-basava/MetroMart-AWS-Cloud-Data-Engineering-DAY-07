"""Member 5: Pre-analytics and post-analytics quality gates."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from src.analytics.glue_catalog import EXPECTED_TABLES
from src.storage.data_lake import LocalS3Lake

BUSINESS_KEYS = {
    "orders": "order_id",
    "payments": "payment_id",
    "inventory_events": "event_id",
    "delivery_events": "event_id",
    "customer_master": "customer_id",
    "stream_events": "event_id",
}

PLAINTEXT_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


def run_pre_analytics_quality_gate(
    lake: LocalS3Lake,
    run_id: str,
    dq_report: dict[str, Any] | None = None,
) -> dict[str, Any]:
    checks: dict[str, dict[str, Any]] = {}
    curated_root = lake.root / lake.zones["curated"]

    # 1. Curated outputs exist for all expected datasets
    missing_tables = []
    parquet_files_map: dict[str, list[Path]] = {}
    for table in EXPECTED_TABLES:
        tdir = curated_root / table
        files = sorted(tdir.rglob("*.parquet")) if tdir.exists() else []
        parquet_files_map[table] = files
        if not files:
            missing_tables.append(table)
    checks["curated_outputs_exist"] = {
        "passed": len(missing_tables) == 0,
        "missing_tables": missing_tables,
        "tables_present": [t for t, fl in parquet_files_map.items() if fl],
    }

    # 2. All Parquet files are readable & valid
    unreadable: list[str] = []
    total_parquet_files = 0
    total_rows_by_table: dict[str, int] = {}
    duplicate_counts: dict[str, int] = {}
    for table, files in parquet_files_map.items():
        if not files:
            continue
        seen_keys: set[str] = set()
        dup_found = 0
        row_total = 0
        bkey = BUSINESS_KEYS[table]
        for f in files:
            total_parquet_files += 1
            try:
                pf = pq.ParquetFile(f)
                tbl = pf.read()
                row_total += tbl.num_rows
                if bkey in tbl.column_names:
                    for val in tbl.column(bkey).to_pylist():
                        sval = str(val)
                        if sval in seen_keys:
                            dup_found += 1
                        else:
                            seen_keys.add(sval)
            except Exception as exc:
                unreadable.append(f"{f.name}: {exc}")
        total_rows_by_table[table] = row_total
        duplicate_counts[table] = dup_found

    checks["parquet_files_readable"] = {
        "passed": len(unreadable) == 0 and total_parquet_files > 0,
        "total_parquet_files": total_parquet_files,
        "unreadable_files": unreadable,
    }

    # 3. Duplicate processing is controlled (zero duplicate business keys across curated tables)
    checks["no_duplicate_business_keys"] = {
        "passed": all(c == 0 for c in duplicate_counts.values()),
        "duplicate_keys_found": duplicate_counts,
        "curated_row_counts": total_rows_by_table,
    }

    # 4. Rejection / DQ report exists & record counts reconcile
    report_path = lake.root / lake.zones["metadata"] / "quality_reports" / f"{run_id}_dq_report.json"
    report_doc = dq_report
    if report_doc is None and report_path.exists():
        report_doc = json.loads(report_path.read_text(encoding="utf-8"))
    report_exists = report_path.exists()
    reconciled = bool(report_doc and report_doc.get("totals", {}).get("all_reconciled", False))
    checks["rejection_report_exists"] = {
        "passed": report_exists,
        "report_path": str(report_path),
    }
    checks["record_counts_reconcile"] = {
        "passed": reconciled,
        "totals": report_doc.get("totals", {}) if report_doc else {},
    }

    # 5. Sensitive customer emails are protected (no plaintext email column & no unmasked email value)
    cust_files = parquet_files_map.get("customer_master", [])
    plaintext_col_found = False
    unmasked_email_found = False
    for f in cust_files:
        tbl = pq.read_table(f)
        if any(c.lower() == "email" for c in tbl.column_names):
            plaintext_col_found = True
        if "email_masked" in tbl.column_names:
            for val in tbl.column("email_masked").to_pylist():
                if val and PLAINTEXT_EMAIL_RE.match(str(val)) and "***" not in str(val):
                    unmasked_email_found = True
    checks["sensitive_emails_protected"] = {
        "passed": (not plaintext_col_found) and (not unmasked_email_found) and len(cust_files) > 0,
        "plaintext_email_column_present": plaintext_col_found,
        "unmasked_email_value_found": unmasked_email_found,
    }

    passed = all(c["passed"] for c in checks.values())
    return {
        "gate": "pre_analytics_data_quality_gate",
        "run_id": run_id,
        "passed": passed,
        "checks": checks,
    }


def run_post_analytics_validation_gate(
    catalog: dict[str, Any],
    analytics_summary: dict[str, Any],
    run_id: str,
) -> dict[str, Any]:
    checks: dict[str, dict[str, Any]] = {}

    # 1. Glue tables available
    expected_count = len(EXPECTED_TABLES)
    reg_count = int(catalog.get("registered_count", 0))
    checks["glue_tables_available"] = {
        "passed": reg_count == expected_count,
        "registered_count": reg_count,
        "expected_count": expected_count,
    }

    # 2. Athena queries succeeded
    queries = analytics_summary.get("queries", {})
    q_count = len(queries)
    csv_ok = all(Path(q["csv_path"]).exists() for q in queries.values())
    pii_ok = all(q.get("pii_check_passed", False) for q in queries.values())
    checks["athena_queries_succeed"] = {
        "passed": q_count >= 6 and csv_ok,
        "query_count": q_count,
        "all_csv_outputs_exist": csv_ok,
    }
    checks["analytics_pii_clean"] = {
        "passed": pii_ok and (not analytics_summary.get("kpis", {}).get("customer_plaintext_email_present", True)),
        "plaintext_email_in_views": analytics_summary.get("kpis", {}).get("customer_plaintext_email_present", True),
    }

    # 3. Sanity KPI check
    kpis = analytics_summary.get("kpis", {})
    checks["kpi_sanity"] = {
        "passed": int(kpis.get("unique_orders", 0)) > 0 and float(kpis.get("total_net_sales", 0.0)) >= 0.0,
        "unique_orders": int(kpis.get("unique_orders", 0)),
        "total_net_sales": float(kpis.get("total_net_sales", 0.0)),
    }

    passed = all(c["passed"] for c in checks.values())
    return {
        "gate": "post_analytics_validation_gate",
        "run_id": run_id,
        "passed": passed,
        "checks": checks,
    }
