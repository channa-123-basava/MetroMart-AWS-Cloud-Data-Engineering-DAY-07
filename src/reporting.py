import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def save_metrics(metrics: dict[str, Any], metrics_dir: Path) -> None:
    metrics_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = metrics_dir / "latest.json"
    metrics_path.write_text(
        json.dumps(metrics, indent=2), encoding="utf-8"
    )
    csv_path = metrics_dir / "latest.csv"
    rows = []
    for dataset, values in metrics["datasets"].items():
        for metric, value in values.items():
            if metric != "rejection_reason_counts":
                rows.append(
                    {
                        "dataset": dataset,
                        "metric": metric,
                        "value": value,
                    }
                )
    with csv_path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=["dataset", "metric", "value"])
        writer.writeheader()
        writer.writerows(rows)


def save_run_evidence(
    evidence_dir: Path, run_id: str, evidence: dict[str, Any]
) -> None:
    evidence_dir.mkdir(parents=True, exist_ok=True)
    path = evidence_dir / f"{run_id}.json"
    path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")


def print_summary(metrics: dict[str, Any]) -> None:
    print("METROMART ETL PIPELINE EXECUTION")
    print(f"Run ID: {metrics['run_id']}")
    print(f"Execution Status: {metrics['execution_status']}")
    print(f"Total Input Records: {metrics['total_input_records']}")
    print(f"Accepted Records: {metrics['accepted_records']}")
    print(f"Rejected Records: {metrics['rejected_records']}")
    print(f"Duplicate Records: {metrics['duplicate_records']}")
    print(f"Data Quality Percentage: {metrics['data_quality_percentage']:.2f}%")
    print(f"Curated Datasets Generated: {metrics['curated_datasets_generated']}")
    print(
        f"Quarantine Datasets Generated: "
        f"{metrics['quarantine_datasets_generated']}"
    )
    print(f"Execution Duration: {metrics['execution_duration_seconds']:.2f}s")

