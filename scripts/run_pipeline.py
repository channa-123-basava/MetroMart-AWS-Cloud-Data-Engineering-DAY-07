"""Member 5 CLI: End-to-end orchestrated MetroMart Day 07 pipeline with recovery & evidence export."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from src.common.config import load_pipeline_config, resolve_repo_path
from src.ingestion.data_generator import generate_synthetic_dataset
from src.orchestration.state_machine import MetroMartPipelineOrchestrator
from src.storage.data_lake import LocalS3Lake


def _render_markdown_summary(report: dict) -> str:
    kpis = report.get("stage_outputs_summary", {}).get("kpis", {})
    cost = report.get("stage_outputs_summary", {}).get("cost_optimization", {})
    lines = [
        "# MetroMart Day 07 – End-to-End Pipeline Execution Report",
        "",
        f"- **Run ID:** `{report['run_id']}`",
        f"- **Overall Status:** `{report['overall_status']}`",
        f"- **Start Time:** `{report['start_time']}`",
        f"- **End Time:** `{report['end_time']}`",
        f"- **Runtime (s):** `{report['runtime_seconds']}`",
        f"- **Input Records:** `{report['input_count']:,}`",
        f"- **Accepted Records:** `{report['accepted_count']:,}`",
        f"- **Rejected Records:** `{report['rejected_count']:,}`",
        f"- **Duplicate Records:** `{report['duplicate_count']:,}`",
        f"- **Retry Count:** `{report['retry_count']}`",
        f"- **Failed Stage:** `{report['failed_stage']}`",
        f"- **Error Summary:** `{report['error_summary']}`",
        "",
        "## Business KPIs & Governance",
        f"- **Unique Curated Orders:** `{kpis.get('unique_orders', 0):,}`",
        f"- **Total Gross Sales:** INR `{kpis.get('total_gross_sales', 0.0):,.2f}`",
        f"- **Total Net Sales:** INR `{kpis.get('total_net_sales', 0.0):,.2f}`",
        f"- **Curated Stream Events:** `{kpis.get('stream_events_curated', 0):,}` (Late: `{kpis.get('stream_late_events', 0):,}`)",
        f"- **Plaintext Customer Email Present:** `{kpis.get('customer_plaintext_email_present')}`",
        f"- **Partition-Pruned Scan Reduction:** `{cost.get('partition_pruned_scan_reduction_pct', 0)}%`",
        "",
        "## Stage Execution Breakdown",
        "| Stage | Status | Attempts | Runtime (s) | Error Category |",
        "|---|---|---:|---:|---|",
    ]
    for st in report.get("stages", []):
        lines.append(
            f"| `{st['stage_name']}` | `{st['status']}` | {st['attempts']} | {st['runtime_seconds']} | `{st.get('error_category') or '-'}` |"
        )
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Run MetroMart Day 07 orchestrated pipeline (Member 5)")
    parser.add_argument("--fresh", action="store_true", help="Reset data_lake and incoming_data before running")
    parser.add_argument("--generate-data", action="store_true", help="Generate synthetic dataset if missing or with --fresh")
    parser.add_argument("--run-id", default=None, help="Explicit run ID")
    parser.add_argument("--resume-run-id", default=None, help="Resume a previously failed run safely from checkpoint")
    parser.add_argument("--fail-at-stage", default=None, help="Inject failure at stage for recovery demonstration")
    parser.add_argument("--export-evidence", action="store_true", help="Export execution report to docs/evidence/member5/")
    args = parser.parse_args()

    cfg = load_pipeline_config()
    lake_root = resolve_repo_path(cfg["storage"]["local_root"])
    incoming_root = resolve_repo_path(cfg["storage"]["incoming_root"])

    if args.fresh and not args.resume_run_id:
        if lake_root.exists():
            shutil.rmtree(lake_root)
        if incoming_root.exists():
            shutil.rmtree(incoming_root)

    if args.fresh or args.generate_data or not (incoming_root / "orders_batch.csv").exists():
        gen = generate_synthetic_dataset(output_dir=incoming_root, config=cfg, include_imperfections=True)
        print(f"[DataGen] Generated synthetic dataset: {gen['row_counts']}")

    lake = LocalS3Lake(root=lake_root, config=cfg)
    orchestrator = MetroMartPipelineOrchestrator(lake=lake, config=cfg)

    is_resume = args.resume_run_id is not None
    run_id = args.resume_run_id or args.run_id
    report = orchestrator.run(
        incoming_dir=incoming_root,
        run_id=run_id,
        resume=is_resume,
        fail_at_stage=args.fail_at_stage,
    )

    print(
        f"[Pipeline] run_id={report['run_id']} status={report['overall_status']} "
        f"runtime={report['runtime_seconds']}s input={report['input_count']} "
        f"accepted={report['accepted_count']} rejected={report['rejected_count']} "
        f"duplicates={report['duplicate_count']} retries={report['retry_count']}"
    )
    if report["failed_stage"]:
        print(f"[Pipeline] FAILED at stage={report['failed_stage']} error={report['error_summary']}")

    if args.export_evidence:
        ev_dir = REPO_ROOT / "docs" / "evidence" / "member5"
        ev_dir.mkdir(parents=True, exist_ok=True)
        (ev_dir / "e2e_execution_report.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        (ev_dir / "e2e_execution_report.md").write_text(_render_markdown_summary(report), encoding="utf-8")
        metrics_sum = {
            "run_id": report["run_id"],
            "overall_status": report["overall_status"],
            "runtime_seconds": report["runtime_seconds"],
            "input_count": report["input_count"],
            "accepted_count": report["accepted_count"],
            "rejected_count": report["rejected_count"],
            "duplicate_count": report["duplicate_count"],
            "retry_count": report["retry_count"],
            "kpis": report.get("stage_outputs_summary", {}).get("kpis", {}),
            "cost_optimization": report.get("stage_outputs_summary", {}).get("cost_optimization", {}),
            "cloudwatch_any_alarm_firing": report.get("stage_outputs_summary", {}).get("cloudwatch_any_alarm_firing"),
            "stage_count": len(report.get("stages", [])),
        }
        (ev_dir / "pipeline_metrics_summary.json").write_text(json.dumps(metrics_sum, indent=2, default=str), encoding="utf-8")
        print(f"[Evidence] Exported Member 5 E2E evidence to {ev_dir}")

    if report["overall_status"] == "FAILED":
        sys.exit(1)


if __name__ == "__main__":
    main()
