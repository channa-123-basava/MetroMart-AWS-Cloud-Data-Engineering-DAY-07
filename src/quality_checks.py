from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class DatasetMetrics:
    total_input_records: int
    accepted_records: int
    rejected_records: int
    duplicate_records: int
    missing_field_records: int
    invalid_timestamp_records: int
    invalid_monetary_records: int
    invalid_status_records: int
    referential_integrity_failures: int
    data_quality_percentage: float
    rejection_reason_counts: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_input_records": self.total_input_records,
            "accepted_records": self.accepted_records,
            "rejected_records": self.rejected_records,
            "duplicate_records": self.duplicate_records,
            "missing_field_records": self.missing_field_records,
            "invalid_timestamp_records": self.invalid_timestamp_records,
            "invalid_monetary_records": self.invalid_monetary_records,
            "invalid_status_records": self.invalid_status_records,
            "referential_integrity_failures": self.referential_integrity_failures,
            "data_quality_percentage": round(self.data_quality_percentage, 2),
            "rejection_reason_counts": self.rejection_reason_counts,
        }


def _reason_counts(rejected: DataFrame) -> dict[str, int]:
    if rejected.rdd.isEmpty():
        return {}
    rows = (
        rejected.select(F.explode("_rejection_reasons").alias("reason"))
        .groupBy("reason")
        .count()
        .collect()
    )
    return {row["reason"]: row["count"] for row in rows}


def calculate_dataset_metrics(
    source_count: int,
    accepted: DataFrame,
    rejected: DataFrame,
    duplicate_count: int,
    referential_failure_count: int,
) -> DatasetMetrics:
    accepted_count = accepted.count()
    rejected_count = rejected.count()
    reason_counts = _reason_counts(rejected)
    missing = sum(
        count for reason, count in reason_counts.items() if "missing" in reason
    )
    invalid_timestamp = sum(
        count
        for reason, count in reason_counts.items()
        if "timestamp" in reason or "event_time" in reason
    )
    invalid_monetary = sum(
        count
        for reason, count in reason_counts.items()
        if "amount" in reason or "price" in reason or "discount" in reason
    )
    invalid_status = sum(
        count for reason, count in reason_counts.items() if "status" in reason
    )
    percentage = (
        (accepted_count / source_count * 100.0) if source_count else 0.0
    )
    metrics = DatasetMetrics(
        total_input_records=source_count,
        accepted_records=accepted_count,
        rejected_records=rejected_count,
        duplicate_records=duplicate_count,
        missing_field_records=missing,
        invalid_timestamp_records=invalid_timestamp,
        invalid_monetary_records=invalid_monetary,
        invalid_status_records=invalid_status,
        referential_integrity_failures=referential_failure_count,
        data_quality_percentage=percentage,
        rejection_reason_counts=reason_counts,
    )
    reconciled = accepted_count + rejected_count + duplicate_count
    if reconciled != source_count:
        raise ValueError(
            f"Record reconciliation failed: {accepted_count}+{rejected_count}+"
            f"{duplicate_count}={reconciled}, expected {source_count}"
        )
    return metrics

