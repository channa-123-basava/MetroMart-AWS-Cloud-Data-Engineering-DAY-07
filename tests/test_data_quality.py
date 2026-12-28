from datetime import datetime
from decimal import Decimal

from pyspark.sql.types import StructType

from src.config import ORDERS_SCHEMA
from src.data_cleaner import clean_orders, split_rejected
from src.quality_checks import calculate_dataset_metrics


def test_clean_orders_rejects_bad_records_and_multiple_reasons(spark):
    rows = [
        (
            "O1",
            "C1",
            "P1",
            "mobile",
            datetime(2026, 12, 1),
            2,
            Decimal("10.00"),
            Decimal("1.00"),
            "placed",
        ),
        (
            "",
            "C1",
            "P1",
            "web",
            None,
            -1,
            Decimal("-2.00"),
            Decimal("1.00"),
            "UNKNOWN",
        ),
    ]
    df = spark.createDataFrame(rows, ORDERS_SCHEMA)
    cleaned = clean_orders(df, "test-run")
    accepted, rejected = split_rejected(cleaned)
    assert accepted.count() == 1
    assert rejected.count() == 1
    reasons = rejected.first()["_rejection_reasons"]
    assert "missing_order_id" in reasons
    assert "invalid_order_timestamp" in reasons
    assert "invalid_quantity" in reasons


def test_quality_metrics_reconcile_records(spark):
    rows = [
        (
            "O1",
            "C1",
            "P1",
            "mobile",
            datetime(2026, 12, 1),
            2,
            Decimal("10.00"),
            Decimal("1.00"),
            "placed",
        )
    ]
    df = spark.createDataFrame(rows, ORDERS_SCHEMA)
    cleaned = clean_orders(df, "test-run")
    accepted, rejected = split_rejected(cleaned)
    metrics = calculate_dataset_metrics(1, accepted, rejected, 0, 0)
    assert metrics.accepted_records == 1
    assert metrics.rejected_records == 0
    assert metrics.data_quality_percentage == 100.0


def test_schema_validation_detects_missing_and_unexpected_columns(spark):
    from src.schema_validator import validate_schema

    df = spark.createDataFrame([("O1", "C1")], ["order_id", "extra"])
    result = validate_schema(df, ["order_id", "customer_id"])
    assert result.missing_required_columns == ("customer_id",)
    assert result.unexpected_columns == ("extra",)

