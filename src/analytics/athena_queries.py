"""Member 4: Athena-compatible SQL analytics engine backed by DuckDB over curated Parquet."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from src.storage.data_lake import LocalS3Lake


def _sql_glob(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def _register_duckdb_views(con: duckdb.DuckDBPyConnection, lake: LocalS3Lake) -> list[str]:
    curated = lake.root / lake.zones["curated"]
    loaded: list[str] = []

    partitioned = ["orders", "payments", "inventory_events", "delivery_events", "stream_events"]
    for name in partitioned:
        tdir = curated / name
        if list(tdir.rglob("*.parquet")):
            glob_expr = _sql_glob(tdir / "*" / "*.parquet")
            con.execute(
                f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{glob_expr}', hive_partitioning=true, union_by_name=true)"
            )
            loaded.append(name)

    cust_dir = curated / "customer_master"
    if list(cust_dir.rglob("*.parquet")):
        glob_expr = _sql_glob(cust_dir / "*.parquet")
        # Governance guard: explicitly select non-PII / masked / hashed fields only!
        con.execute(
            f"""
            CREATE OR REPLACE VIEW customer_master AS
            SELECT customer_id, city, customer_segment, email_masked, email_hash, ingestion_time, run_id
            FROM read_parquet('{glob_expr}', union_by_name=true)
            """
        )
        loaded.append("customer_master")
    return loaded


def _load_dq_history(lake: LocalS3Lake) -> pd.DataFrame:
    qdir = lake.root / lake.zones["metadata"] / "quality_reports"
    rows: list[dict[str, Any]] = []
    if qdir.exists():
        for jf in sorted(qdir.glob("*_dq_report.json")):
            with jf.open("r", encoding="utf-8") as fh:
                doc = json.load(fh)
            gen_at = doc.get("generated_at")
            run_id = doc.get("run_id")
            for src, stats in doc.get("sources", {}).items():
                rows.append(
                    {
                        "run_id": run_id,
                        "source": src,
                        "generated_at": gen_at,
                        "input_records": int(stats.get("input_records", 0)),
                        "accepted_records": int(stats.get("accepted_records", 0)),
                        "rejected_records": int(stats.get("rejected_records", 0)),
                        "duplicate_records": int(stats.get("duplicate_records", 0)),
                        "rejection_rate_pct": float(stats.get("rejection_rate_pct", 0.0)),
                        "late_event_count": int(stats.get("late_event_count", 0)),
                        "reconciled": bool(stats.get("reconciled", True)),
                    }
                )
    if not rows:
        return pd.DataFrame(
            columns=[
                "run_id",
                "source",
                "generated_at",
                "input_records",
                "accepted_records",
                "rejected_records",
                "duplicate_records",
                "rejection_rate_pct",
                "late_event_count",
                "reconciled",
            ]
        )
    return pd.DataFrame(rows)


def compute_cost_optimization_evidence(lake: LocalS3Lake) -> dict[str, Any]:
    """Advanced Extension C: Measure actual byte scan reduction (Raw CSV vs Parquet vs Partition Pruning)."""
    raw_dir = lake.root / lake.zones["raw"]
    curated_orders = lake.root / lake.zones["curated"] / "orders"
    raw_orders_files = list((raw_dir / "source=orders").rglob("*.csv")) if (raw_dir / "source=orders").exists() else []
    raw_orders_bytes = sum(f.stat().st_size for f in raw_orders_files)

    curated_pq_files = sorted(curated_orders.rglob("*.parquet")) if curated_orders.exists() else []
    curated_orders_bytes = sum(f.stat().st_size for f in curated_pq_files)
    single_day_bytes = curated_pq_files[-1].stat().st_size if curated_pq_files else 0

    all_raw_bytes = sum(f.stat().st_size for f in raw_dir.rglob("*") if f.is_file()) if raw_dir.exists() else 0
    all_curated_bytes = sum(f.stat().st_size for f in (lake.root / lake.zones["curated"]).rglob("*.parquet")) if (lake.root / lake.zones["curated"]).exists() else 0

    # AWS Athena pricing: $5.00 per TB scanned
    athena_rate_per_byte = 5.0 / (1024 ** 4)
    compression_reduction_pct = round((1.0 - (curated_orders_bytes / raw_orders_bytes)) * 100.0, 2) if raw_orders_bytes else 0.0
    pruned_reduction_pct = round((1.0 - (single_day_bytes / raw_orders_bytes)) * 100.0, 2) if raw_orders_bytes else 0.0

    return {
        "raw_orders_csv_bytes": raw_orders_bytes,
        "curated_orders_parquet_bytes": curated_orders_bytes,
        "single_day_partition_parquet_bytes": single_day_bytes,
        "parquet_file_count": len(curated_pq_files),
        "all_raw_zone_bytes": all_raw_bytes,
        "all_curated_parquet_bytes": all_curated_bytes,
        "compression_scan_reduction_pct": compression_reduction_pct,
        "partition_pruned_scan_reduction_pct": pruned_reduction_pct,
        "est_cost_per_1000_queries_raw_csv_usd": round(raw_orders_bytes * 1000 * athena_rate_per_byte, 6),
        "est_cost_per_1000_queries_parquet_pruned_usd": round(single_day_bytes * 1000 * athena_rate_per_byte, 6),
    }


def run_athena_queries(
    lake: LocalS3Lake,
    run_id: str,
    output_dir: Path | None = None,
    role: str = "analytics_readonly",
) -> dict[str, Any]:
    """Executes all 6 mandatory analytics SQL queries + Extension A (5-min window) + Extension C."""
    t0 = time.perf_counter()
    # IAM verification: analytics role must be able to read curated/ and write analytics/athena-results/
    lake._check_access(role=role, action="s3:GetObject", key="curated/orders/part-00000.parquet")
    lake._check_access(role=role, action="s3:PutObject", key=f"analytics/athena-results/{run_id}/summary.json")

    results_dir = output_dir or (lake.root / lake.zones["analytics"] / "athena-results" / run_id)
    results_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(database=":memory:")
    loaded_views = _register_duckdb_views(con, lake)
    dq_df = _load_dq_history(lake)
    con.register("dq_history", dq_df)

    sql_map: dict[str, str] = {
        "q01_daily_net_sales_by_channel_city": """
            SELECT
                CAST(o.order_date AS VARCHAR) AS order_date,
                o.channel,
                COALESCE(c.city, 'UNKNOWN') AS city,
                COUNT(DISTINCT o.order_id) AS order_count,
                SUM(o.quantity) AS total_units,
                ROUND(SUM(o.gross_amount), 2) AS gross_sales,
                ROUND(SUM(o.discount), 2) AS total_discount,
                ROUND(SUM(o.net_amount), 2) AS net_sales
            FROM orders o
            LEFT JOIN customer_master c ON o.customer_id = c.customer_id
            WHERE o.order_status NOT IN ('CANCELLED')
            GROUP BY 1, 2, 3
            ORDER BY 1 DESC, net_sales DESC
        """,
        "q02_top_10_products": """
            SELECT
                o.product_id,
                COUNT(DISTINCT o.order_id) AS order_count,
                SUM(o.quantity) AS total_quantity,
                ROUND(SUM(o.net_amount), 2) AS total_net_sales,
                ROUND(AVG(o.unit_price), 2) AS avg_unit_price
            FROM orders o
            WHERE o.order_status NOT IN ('CANCELLED')
            GROUP BY o.product_id
            ORDER BY total_net_sales DESC, total_quantity DESC
            LIMIT 10
        """,
        "q03_payment_order_reconciliation": """
            WITH order_totals AS (
                SELECT order_id, ROUND(net_amount, 2) AS order_net_amount, order_status
                FROM orders
            ),
            pay_totals AS (
                SELECT
                    order_id,
                    COUNT(payment_id) AS payment_count,
                    ROUND(SUM(CASE WHEN payment_status = 'SETTLED' THEN payment_amount ELSE 0 END), 2) AS settled_amount,
                    ROUND(SUM(payment_amount), 2) AS total_payment_amount
                FROM payments
                GROUP BY order_id
            ),
            joined AS (
                SELECT
                    COALESCE(o.order_id, p.order_id) AS order_id,
                    o.order_net_amount,
                    p.settled_amount,
                    p.total_payment_amount,
                    p.payment_count,
                    CASE
                        WHEN o.order_id IS NULL THEN 'UNMATCHED_PAYMENT'
                        WHEN p.order_id IS NULL THEN 'UNPAID_ORDER'
                        WHEN ABS(COALESCE(o.order_net_amount, 0) - COALESCE(p.total_payment_amount, 0)) > 0.01 THEN 'AMOUNT_MISMATCH'
                        ELSE 'MATCHED'
                    END AS reconciliation_status
                FROM order_totals o
                FULL OUTER JOIN pay_totals p ON o.order_id = p.order_id
            )
            SELECT
                reconciliation_status,
                COUNT(*) AS record_count,
                ROUND(SUM(COALESCE(order_net_amount, 0)), 2) AS total_order_amount,
                ROUND(SUM(COALESCE(total_payment_amount, 0)), 2) AS total_payment_amount
            FROM joined
            GROUP BY reconciliation_status
            ORDER BY record_count DESC
        """,
        "q04_inventory_movement_by_product_location": """
            SELECT
                product_id,
                location_id,
                COUNT(*) AS event_count,
                SUM(CASE WHEN stock_change > 0 THEN stock_change ELSE 0 END) AS units_in,
                SUM(CASE WHEN stock_change < 0 THEN stock_change ELSE 0 END) AS units_out,
                SUM(stock_change) AS net_stock_change
            FROM inventory_events
            GROUP BY product_id, location_id
            ORDER BY ABS(SUM(stock_change)) DESC, product_id ASC
            LIMIT 100
        """,
        "q05_delivery_status_ageing_missing": """
            WITH latest_delivery AS (
                SELECT
                    order_id,
                    delivery_status,
                    event_timestamp,
                    ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY event_timestamp DESC) AS rn
                FROM delivery_events
            ),
            ref_time AS (
                SELECT COALESCE(MAX(CAST(order_timestamp AS TIMESTAMP)), CURRENT_TIMESTAMP) AS as_of_ts
                FROM orders
            ),
            order_del AS (
                SELECT
                    o.order_id,
                    COALESCE(d.delivery_status, 'NO_DELIVERY_EVENT') AS delivery_status,
                    CASE
                        WHEN d.order_id IS NULL THEN 'MISSING_DELIVERY_EVENT'
                        WHEN date_diff('hour', CAST(o.order_timestamp AS TIMESTAMP), CAST(d.event_timestamp AS TIMESTAMP)) <= 24 THEN '0-24h'
                        WHEN date_diff('hour', CAST(o.order_timestamp AS TIMESTAMP), CAST(d.event_timestamp AS TIMESTAMP)) <= 72 THEN '25-72h'
                        WHEN date_diff('hour', CAST(o.order_timestamp AS TIMESTAMP), CAST(d.event_timestamp AS TIMESTAMP)) <= 168 THEN '73-168h'
                        ELSE '>168h'
                    END AS ageing_bucket,
                    ROUND(date_diff('minute', CAST(o.order_timestamp AS TIMESTAMP), COALESCE(CAST(d.event_timestamp AS TIMESTAMP), r.as_of_ts)) / 60.0, 2) AS ageing_hours
                FROM orders o
                CROSS JOIN ref_time r
                LEFT JOIN latest_delivery d ON o.order_id = d.order_id AND d.rn = 1
            )
            SELECT
                delivery_status,
                ageing_bucket,
                COUNT(*) AS order_count,
                ROUND(AVG(ageing_hours), 2) AS avg_ageing_hours
            FROM order_del
            GROUP BY delivery_status, ageing_bucket
            ORDER BY order_count DESC
        """,
        "q06_data_freshness_and_quality_summary": """
            SELECT
                source,
                COUNT(DISTINCT run_id) AS run_count,
                MAX(generated_at) AS latest_run_at,
                SUM(input_records) AS total_input_records,
                SUM(accepted_records) AS total_accepted_records,
                SUM(rejected_records) AS total_rejected_records,
                SUM(duplicate_records) AS total_duplicate_records,
                SUM(late_event_count) AS total_late_events,
                ROUND(CASE WHEN SUM(input_records) > 0 THEN SUM(rejected_records) * 100.0 / SUM(input_records) ELSE 0 END, 4) AS rejection_rate_pct
            FROM dq_history
            GROUP BY source
            ORDER BY source ASC
        """,
        "q07_rolling_5min_event_window": """
            SELECT
                strftime(time_bucket(INTERVAL '5 minutes', CAST(event_time AS TIMESTAMP)), '%Y-%m-%d %H:%M:%S') AS window_start,
                COUNT(*) AS event_count,
                SUM(CASE WHEN event_type IN ('ORDER_CREATED', 'PAYMENT_CAPTURED') THEN 1 ELSE 0 END) AS revenue_event_count,
                ROUND(SUM(CASE WHEN event_type IN ('ORDER_CREATED', 'PAYMENT_CAPTURED') THEN COALESCE(payload_amount, 0) ELSE 0 END), 2) AS window_total_amount,
                SUM(CASE WHEN is_late_event THEN 1 ELSE 0 END) AS late_events_in_window
            FROM stream_events
            GROUP BY 1
            ORDER BY 1 DESC
            LIMIT 50
        """,
    }

    query_outputs: dict[str, dict[str, Any]] = {}
    kpi_snapshot: dict[str, Any] = {}

    for qname, sql in sql_map.items():
        qt0 = time.perf_counter()
        df_res = con.execute(sql).df()
        q_elapsed = round(time.perf_counter() - qt0, 4)
        csv_path = results_dir / f"{qname}.csv"
        df_res.to_csv(csv_path, index=False)
        query_outputs[qname] = {
            "row_count": len(df_res),
            "duration_seconds": q_elapsed,
            "csv_path": str(csv_path),
            "preview": json.loads(df_res.head(5).to_json(orient="records")),
            "pii_check_passed": not any("email" in c.lower() and c.lower() != "email_masked" for c in df_res.columns),
        }

    # Global headline KPIs directly from curated tables
    kpi_row = con.execute(
        """
        SELECT
            COUNT(DISTINCT order_id) AS unique_orders,
            ROUND(SUM(gross_amount), 2) AS total_gross_sales,
            ROUND(SUM(net_amount), 2) AS total_net_sales,
            ROUND(SUM(discount), 2) AS total_discount,
            MIN(CAST(order_date AS VARCHAR)) AS min_order_date,
            MAX(CAST(order_date AS VARCHAR)) AS max_order_date
        FROM orders
        """
    ).fetchone()
    stream_kpi = con.execute(
        "SELECT COUNT(*) AS stream_events, SUM(CASE WHEN is_late_event THEN 1 ELSE 0 END) AS late_events FROM stream_events"
    ).fetchone() if "stream_events" in loaded_views else (0, 0)
    cust_cols = [r[0] for r in con.execute("DESCRIBE customer_master").fetchall()] if "customer_master" in loaded_views else []

    kpi_snapshot = {
        "unique_orders": int(kpi_row[0] or 0),
        "total_gross_sales": float(kpi_row[1] or 0.0),
        "total_net_sales": float(kpi_row[2] or 0.0),
        "total_discount": float(kpi_row[3] or 0.0),
        "min_order_date": kpi_row[4],
        "max_order_date": kpi_row[5],
        "stream_events_curated": int(stream_kpi[0] or 0),
        "stream_late_events": int(stream_kpi[1] or 0),
        "customer_plaintext_email_present": "email" in [c.lower() for c in cust_cols],
    }

    cost_opt = compute_cost_optimization_evidence(lake)
    con.close()

    elapsed = round(time.perf_counter() - t0, 4)
    summary = {
        "run_id": run_id,
        "engine": "duckdb_athena_equivalent",
        "executed_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": elapsed,
        "views_loaded": loaded_views,
        "query_count": len(query_outputs),
        "queries": query_outputs,
        "kpis": kpi_snapshot,
        "cost_optimization": cost_opt,
    }
    summary_path = results_dir / "analytics_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary
