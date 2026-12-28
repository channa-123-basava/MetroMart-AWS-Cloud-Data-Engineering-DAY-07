"""Member 4: Generates real Matplotlib PNG charts, structured Markdown report, and HTML dashboard."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def generate_analytics_artifacts(
    analytics_summary: dict[str, Any],
    dq_report: dict[str, Any],
    cw_metrics: dict[str, Any],
    output_dir: Path,
) -> dict[str, str]:
    output_dir.mkdir(parents=True, exist_ok=True)
    charts_dir = output_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)

    queries = analytics_summary["queries"]
    kpis = analytics_summary["kpis"]
    cost = analytics_summary["cost_optimization"]

    # Chart 1: Daily net sales by channel
    q1 = pd.read_csv(queries["q01_daily_net_sales_by_channel_city"]["csv_path"])
    chart1 = charts_dir / "01_daily_sales_by_channel.png"
    pivot = q1.pivot_table(index="order_date", columns="channel", values="net_sales", aggfunc="sum", fill_value=0)
    fig, ax = plt.subplots(figsize=(10, 4.5))
    pivot.plot(ax=ax, marker="o", linewidth=1.8)
    ax.set_title("MetroMart Daily Net Sales by Channel (INR)")
    ax.set_xlabel("Order Date")
    ax.set_ylabel("Net Sales (INR)")
    ax.grid(True, alpha=0.3)
    plt.xticks(rotation=35, ha="right")
    plt.tight_layout()
    fig.savefig(chart1, dpi=130)
    plt.close(fig)

    # Chart 2: Top 10 products by net sales
    q2 = pd.read_csv(queries["q02_top_10_products"]["csv_path"])
    chart2 = charts_dir / "02_top_10_products.png"
    fig, ax = plt.subplots(figsize=(9.5, 4.5))
    q2_sorted = q2.sort_values("total_net_sales", ascending=True)
    ax.barh(q2_sorted["product_id"], q2_sorted["total_net_sales"], color="#1f6feb")
    ax.set_title("Top 10 Products by Net Sales (INR)")
    ax.set_xlabel("Net Sales (INR)")
    ax.grid(True, axis="x", alpha=0.3)
    plt.tight_layout()
    fig.savefig(chart2, dpi=130)
    plt.close(fig)

    # Chart 3: Payment vs Order Reconciliation
    q3 = pd.read_csv(queries["q03_payment_order_reconciliation"]["csv_path"])
    chart3 = charts_dir / "03_payment_reconciliation.png"
    fig, ax = plt.subplots(figsize=(8.5, 4.2))
    colors = ["#2da44e" if s == "MATCHED" else "#d97706" if s == "AMOUNT_MISMATCH" else "#cf222e" for s in q3["reconciliation_status"]]
    ax.bar(q3["reconciliation_status"], q3["record_count"], color=colors)
    ax.set_title("Payment & Order Reconciliation Breakdown")
    ax.set_ylabel("Record Count")
    for idx, val in enumerate(q3["record_count"]):
        ax.text(idx, val, f"{val:,}", ha="center", va="bottom", fontsize=9)
    plt.xticks(rotation=15, ha="right")
    plt.tight_layout()
    fig.savefig(chart3, dpi=130)
    plt.close(fig)

    # Chart 4: Data Quality Accepted / Duplicate / Rejected by Source
    sources = list(dq_report["sources"].keys())
    accepted = [dq_report["sources"][s]["accepted_records"] for s in sources]
    duplicates = [dq_report["sources"][s]["duplicate_records"] for s in sources]
    rejected = [dq_report["sources"][s]["rejected_records"] for s in sources]
    chart4 = charts_dir / "04_data_quality_summary.png"
    fig, ax = plt.subplots(figsize=(9.5, 4.5))
    x = range(len(sources))
    ax.bar(x, accepted, label="Accepted", color="#2da44e")
    ax.bar(x, duplicates, bottom=accepted, label="Duplicates", color="#d97706")
    bottom_rej = [a + d for a, d in zip(accepted, duplicates)]
    ax.bar(x, rejected, bottom=bottom_rej, label="Rejected", color="#cf222e")
    ax.set_xticks(list(x))
    ax.set_xticklabels(sources, rotation=15, ha="right")
    ax.set_title("Data Quality Counts by Source")
    ax.set_ylabel("Records")
    ax.legend()
    plt.tight_layout()
    fig.savefig(chart4, dpi=130)
    plt.close(fig)

    # Structured Markdown report
    md_lines = [
        "# MetroMart Day 07 – Analytics & Operations Report",
        "",
        f"- **Run ID:** `{analytics_summary['run_id']}`",
        f"- **SQL Engine:** `{analytics_summary['engine']}` (Athena-equivalent SQL over Snappy Parquet)",
        f"- **Unique Curated Orders:** `{kpis['unique_orders']:,}`",
        f"- **Gross Sales:** INR `{kpis['total_gross_sales']:,.2f}`",
        f"- **Net Sales:** INR `{kpis['total_net_sales']:,.2f}`",
        f"- **Curated Stream Events:** `{kpis['stream_events_curated']:,}` (Late events detected: `{kpis['stream_late_events']:,}`)",
        f"- **Plaintext Customer Email Exposed:** `{kpis['customer_plaintext_email_present']}`",
        "",
        "## Operational Metrics & CloudWatch Alarms",
        f"- **Successful Run %:** `{cw_metrics['metrics']['SuccessfulRunPercentage']}%`",
        f"- **Ingestion Latency:** `{cw_metrics['metrics']['IngestionLatencySeconds']}s`",
        f"- **Rejected Record Rate:** `{cw_metrics['metrics']['RejectedRecordRatePct']}%`",
        f"- **Any Alarm Firing:** `{cw_metrics['any_alarm_firing']}`",
        "",
        "## Cost Optimisation Evidence (Extension C – Measured Bytes)",
        f"- **Raw Orders CSV Size:** `{cost['raw_orders_csv_bytes']:,}` bytes",
        f"- **Curated Orders Parquet (All Days):** `{cost['curated_orders_parquet_bytes']:,}` bytes (`{cost['compression_scan_reduction_pct']}%` reduction)",
        f"- **Single-Day Partition Pruned Parquet:** `{cost['single_day_partition_parquet_bytes']:,}` bytes (`{cost['partition_pruned_scan_reduction_pct']}%` reduction)",
        "",
        "## Executed Athena-Equivalent Queries",
    ]
    for qname, qinfo in queries.items():
        md_lines.append(f"- `{qname}`: `{qinfo['row_count']}` rows in `{qinfo['duration_seconds']}s` (PII check passed: `{qinfo['pii_check_passed']}`)")
    md_path = output_dir / "analytics_report.md"
    md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    # Standalone HTML dashboard
    top_prod_rows = "".join(
        f"<tr><td>{r['product_id']}</td><td>{r['order_count']:,}</td><td>{r['total_quantity']:,}</td><td>INR {r['total_net_sales']:,.2f}</td></tr>"
        for _, r in q2.iterrows()
    )
    recon_rows = "".join(
        f"<tr><td>{r['reconciliation_status']}</td><td>{r['record_count']:,}</td><td>INR {r['total_order_amount']:,.2f}</td><td>INR {r['total_payment_amount']:,.2f}</td></tr>"
        for _, r in q3.iterrows()
    )
    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>MetroMart Day 07 Data Lake Analytics Dashboard</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; margin: 24px; background: #f6f8fa; color: #1f2328; }}
  h1, h2 {{ color: #0969da; }}
  .cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 12px; margin: 16px 0; }}
  .card {{ background: #fff; border: 1px solid #d0d7de; border-radius: 8px; padding: 14px; }}
  .card .label {{ font-size: 12px; color: #57606a; }}
  .card .val {{ font-size: 22px; font-weight: 700; margin-top: 4px; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(460px, 1fr)); gap: 16px; margin-top: 16px; }}
  .panel {{ background: #fff; border: 1px solid #d0d7de; border-radius: 8px; padding: 16px; }}
  img {{ max-width: 100%; height: auto; border-radius: 4px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ border-bottom: 1px solid #d0d7de; padding: 6px 8px; text-align: left; }}
  th {{ background: #f0f3f6; }}
</style>
</head>
<body>
  <h1>MetroMart Day 07 – Analytics &amp; Governance Dashboard</h1>
  <p>Run ID: <code>{analytics_summary['run_id']}</code> | Engine: <code>{analytics_summary['engine']}</code> | Plaintext Email Exposed: <strong>{kpis['customer_plaintext_email_present']}</strong></p>
  <div class="cards">
    <div class="card"><div class="label">Unique Curated Orders</div><div class="val">{kpis['unique_orders']:,}</div></div>
    <div class="card"><div class="label">Total Net Sales</div><div class="val">INR {kpis['total_net_sales']:,.0f}</div></div>
    <div class="card"><div class="label">Curated Stream Events</div><div class="val">{kpis['stream_events_curated']:,}</div></div>
    <div class="card"><div class="label">Rejected Rate</div><div class="val">{cw_metrics['metrics']['RejectedRecordRatePct']:.2f}%</div></div>
    <div class="card"><div class="label">Scan Reduction (Pruned)</div><div class="val">{cost['partition_pruned_scan_reduction_pct']}%</div></div>
    <div class="card"><div class="label">Ingestion Latency</div><div class="val">{cw_metrics['metrics']['IngestionLatencySeconds']:.2f}s</div></div>
  </div>
  <div class="grid">
    <div class="panel"><h2>Daily Net Sales by Channel</h2><img src="charts/01_daily_sales_by_channel.png" alt="Daily sales"></div>
    <div class="panel"><h2>Top 10 Products</h2><img src="charts/02_top_10_products.png" alt="Top 10 products"></div>
    <div class="panel"><h2>Payment Reconciliation</h2><img src="charts/03_payment_reconciliation.png" alt="Reconciliation"></div>
    <div class="panel"><h2>Data Quality Summary</h2><img src="charts/04_data_quality_summary.png" alt="DQ summary"></div>
  </div>
  <div class="grid">
    <div class="panel"><h2>Top 10 Products Table</h2><table><thead><tr><th>Product</th><th>Orders</th><th>Qty</th><th>Net Sales</th></tr></thead><tbody>{top_prod_rows}</tbody></table></div>
    <div class="panel"><h2>Payment Reconciliation Table</h2><table><thead><tr><th>Status</th><th>Count</th><th>Order Amt</th><th>Payment Amt</th></tr></thead><tbody>{recon_rows}</tbody></table></div>
  </div>
</body>
</html>
"""
    html_path = output_dir / "dashboard.html"
    html_path.write_text(html, encoding="utf-8")

    return {
        "markdown_report": str(md_path),
        "html_dashboard": str(html_path),
        "chart_daily_sales": str(chart1),
        "chart_top_products": str(chart2),
        "chart_reconciliation": str(chart3),
        "chart_data_quality": str(chart4),
    }
