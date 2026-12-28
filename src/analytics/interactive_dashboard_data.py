"""Read only the approved aggregate outputs of one actual local analytics run."""
from pathlib import Path
import csv
import json
from datetime import date
from decimal import Decimal

QUERIES = {
    "sales": ("q01_daily_net_sales_by_channel_city.csv", ("order_date","channel","city","order_count","total_units","gross_sales","total_discount","net_sales")),
    "products": ("q02_top_10_products.csv", ("product_id","order_count","total_quantity","total_net_sales","avg_unit_price")),
    "payments": ("q03_payment_order_reconciliation.csv", ("reconciliation_status","record_count","total_order_amount","total_payment_amount")),
    "inventory": ("q04_inventory_movement_by_product_location.csv", ("product_id","location_id","event_count","units_in","units_out","net_stock_change")),
    "delivery": ("q05_delivery_status_ageing_missing.csv", ("delivery_status","ageing_bucket","order_count","avg_ageing_hours")),
    "quality": ("q06_data_freshness_and_quality_summary.csv", ("source","run_count","latest_run_at","total_input_records","total_accepted_records","total_rejected_records","total_duplicate_records","total_late_events","rejection_rate_pct")),
    "stream": ("q07_rolling_5min_event_window.csv", ("window_start","event_count","revenue_event_count","window_total_amount","late_events_in_window")),
}
NUMERIC = {"order_count","total_units","gross_sales","total_discount","net_sales","total_quantity","total_net_sales","avg_unit_price","record_count","total_order_amount","total_payment_amount","event_count","units_in","units_out","net_stock_change","avg_ageing_hours","run_count","total_input_records","total_accepted_records","total_rejected_records","total_duplicate_records","total_late_events","rejection_rate_pct","revenue_event_count","window_total_amount","late_events_in_window"}

def discover_runs(root):
    root = Path(root)
    if not root.is_dir():
        return []
    return sorted((p for p in root.iterdir() if p.is_dir() and (p/"analytics_summary.json").is_file() and all((p/f).is_file() for f,_ in QUERIES.values())), key=lambda p:p.name, reverse=True)

def load_run(folder):
    folder = Path(folder)
    summary = json.loads((folder/"analytics_summary.json").read_text(encoding="utf-8-sig"))
    tables = {}
    for key,(filename,columns) in QUERIES.items():
        with (folder/filename).open(encoding="utf-8-sig",newline="") as f:
            reader = csv.DictReader(f)
            if not set(columns).issubset(reader.fieldnames or []):
                raise ValueError(f"Missing expected columns: {filename}")
            # Explicit allowlist: never expose extra columns such as email.
            tables[key] = [{c: (Decimal(r[c]) if r[c] and c in NUMERIC else (None if c in NUMERIC else r[c])) for c in columns} for r in reader]
    return summary,tables

def filtered_sales(rows, start, end, channels, cities):
    if start > end:
        raise ValueError("Start date must not exceed end date")
    return [r for r in rows if start<=date.fromisoformat(r["order_date"])<=end and r["channel"] in channels and r["city"] in cities]

def sales_totals(rows):
    return {c:sum((r[c] or Decimal(0) for r in rows),Decimal(0)) for c in ("order_count","total_units","gross_sales","total_discount","net_sales")}

def quality_metrics(rows):
    totals={c:sum((r[c] or Decimal(0) for r in rows),Decimal(0)) for c in ("total_input_records","total_accepted_records","total_rejected_records","total_duplicate_records","total_late_events")}
    n=totals["total_input_records"]
    totals["rejection_rate_pct"]=totals["total_rejected_records"]*100/n if n else None
    totals["reconciled"]=n==totals["total_accepted_records"]+totals["total_rejected_records"]+totals["total_duplicate_records"]
    return totals
