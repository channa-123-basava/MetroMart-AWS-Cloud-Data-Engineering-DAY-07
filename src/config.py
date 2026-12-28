from dataclasses import dataclass
from pathlib import Path

from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class ProjectConfig:
    project_root: Path = PROJECT_ROOT
    raw_dir: Path = PROJECT_ROOT / "data" / "raw"
    quarantine_dir: Path = PROJECT_ROOT / "data" / "quarantine"
    curated_dir: Path = PROJECT_ROOT / "data" / "curated"
    checkpoint_dir: Path = PROJECT_ROOT / "data" / "checkpoints"
    output_dir: Path = PROJECT_ROOT / "output"
    log_dir: Path = PROJECT_ROOT / "output" / "logs"
    metrics_dir: Path = PROJECT_ROOT / "output" / "metrics"
    report_dir: Path = PROJECT_ROOT / "output" / "reports"
    evidence_dir: Path = PROJECT_ROOT / "output" / "execution_evidence"

    def ensure_dirs(self) -> None:
        for directory in (
            self.raw_dir,
            self.quarantine_dir,
            self.curated_dir,
            self.checkpoint_dir,
            self.log_dir,
            self.metrics_dir,
            self.report_dir,
            self.evidence_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)


ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("order_timestamp", TimestampType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DecimalType(18, 2), True),
        StructField("discount", DecimalType(18, 2), True),
        StructField("order_status", StringType(), True),
    ]
)

PAYMENTS_SCHEMA = StructType(
    [
        StructField("payment_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("payment_timestamp", TimestampType(), True),
        StructField("payment_amount", DecimalType(18, 2), True),
        StructField("payment_status", StringType(), True),
        StructField("payment_method", StringType(), True),
    ]
)

INVENTORY_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("location_id", StringType(), True),
        StructField("stock_change", IntegerType(), True),
        StructField("event_type", StringType(), True),
    ]
)

DELIVERY_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("delivery_status", StringType(), True),
        StructField("location_id", StringType(), True),
    ]
)

CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("city", StringType(), True),
        StructField("customer_segment", StringType(), True),
        StructField("email", StringType(), True),
    ]
)

STREAM_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("ingestion_time", TimestampType(), True),
        StructField(
            "payload",
            StructType(
                [
                    StructField("order_id", StringType(), True),
                    StructField("product_id", StringType(), True),
                    StructField("amount", DecimalType(18, 2), True),
                    StructField("location_id", StringType(), True),
                    StructField("status", StringType(), True),
                ]
            ),
            True,
        ),
    ]
)


DATASETS = {
    "orders": {
        "file": "orders_batch.csv",
        "schema": ORDERS_SCHEMA,
        "required": [field.name for field in ORDERS_SCHEMA],
        "key": "order_id",
        "timestamp": "order_timestamp",
    },
    "payments": {
        "file": "payments_batch.csv",
        "schema": PAYMENTS_SCHEMA,
        "required": [field.name for field in PAYMENTS_SCHEMA],
        "key": "payment_id",
        "timestamp": "payment_timestamp",
    },
    "inventory": {
        "file": "inventory_events.csv",
        "schema": INVENTORY_SCHEMA,
        "required": [field.name for field in INVENTORY_SCHEMA],
        "key": "event_id",
        "timestamp": "event_timestamp",
    },
    "deliveries": {
        "file": "delivery_events.csv",
        "schema": DELIVERY_SCHEMA,
        "required": [field.name for field in DELIVERY_SCHEMA],
        "key": "event_id",
        "timestamp": "event_timestamp",
    },
    "customers": {
        "file": "customer_master.csv",
        "schema": CUSTOMER_SCHEMA,
        "required": [field.name for field in CUSTOMER_SCHEMA],
        "key": "customer_id",
        "timestamp": None,
    },
    "stream": {
        "file": "stream_events.json",
        "schema": STREAM_SCHEMA,
        "required": [field.name for field in STREAM_SCHEMA],
        "key": "event_id",
        "timestamp": "event_time",
    },
}

