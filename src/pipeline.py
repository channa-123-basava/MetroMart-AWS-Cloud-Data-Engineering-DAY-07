import json
import logging
import uuid
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import DATASETS, ProjectConfig
from .data_cleaner import (
    clean_customers,
    clean_deliveries,
    clean_inventory,
    clean_orders,
    clean_payments,
    clean_stream,
    split_rejected,
)
from .data_loader import load_csv, load_json_lines
from .deduplicator import deduplicate
from .incremental_processor import IngestionLedger, compute_checksum
from .parquet_writer import write_parquet
from .quality_checks import calculate_dataset_metrics
from .quarantine_manager import write_quarantine
from .reporting import print_summary, save_metrics, save_run_evidence
from .spark_session import create_spark_session
from .streaming_processor import StreamingProcessor
from .transformer import transform_orders


CLEANERS = {
    "orders": clean_orders,
    "payments": clean_payments,
    "inventory": clean_inventory,
    "deliveries": clean_deliveries,
    "customers": clean_customers,
    "stream": clean_stream,
}

PROCESSING_ORDER = [
    "customers",
    "orders",
    "payments",
    "inventory",
    "deliveries",
    "stream",
]


def _configure_logging(config: ProjectConfig) -> logging.Logger:
    config.log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("metromart")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    handler = RotatingFileHandler(
        config.log_dir / "metromart.log",
        maxBytes=5 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    )
    logger.addHandler(handler)
    return logger


def _drop_internal(df: DataFrame) -> DataFrame:
    internal = [
        "_rejection_reasons",
        "_corrupt_record",
        "_source_file",
        "_source_dataset",
        "_run_id",
        "_source_checksum",
        "_source_size",
        "_schema_drift",
        "_processing_timestamp",
        "_stream_offset",
    ]
    return df.drop(*[column for column in internal if column in df.columns])


def _latest_timestamp(
    frames: dict[str, DataFrame], timestamp_columns: dict[str, str]
) -> datetime | None:
    values = []
    for name, column in timestamp_columns.items():
        frame = frames.get(name)
        if frame is not None and column in frame.columns:
            row = frame.agg(F.max(column).alias("latest")).first()
            if row and row["latest"]:
                values.append(row["latest"])
    return max(values) if values else None


def _process_dataset(
    spark: SparkSession,
    config: ProjectConfig,
    ledger: IngestionLedger,
    name: str,
    spec: dict[str, Any],
    run_id: str,
    logger: logging.Logger,
    force: bool,
    stream_processor: StreamingProcessor,
) -> tuple[dict[str, Any] | None, bool]:
    path = config.raw_dir / spec["file"]
    checksum = compute_checksum(path)
    if not force and ledger.is_completed(checksum):
        logger.info("Skipping already processed file %s", path.name)
        return None, True

    ledger.record_processing(path, run_id)
    try:
        if name == "stream":
            df, unexpected = load_json_lines(
                spark,
                path,
                spec["schema"],
                spec["required"],
                name,
                run_id,
                checksum,
            )
        else:
            df, unexpected = load_csv(
                spark,
                path,
                spec["schema"],
                spec["required"],
                name,
                run_id,
                checksum,
            )
        source_count = df.count()
        cleaned = CLEANERS[name](df, run_id)
        if name == "stream":
            cleaned = stream_processor.process(cleaned)
        accepted, rejected = split_rejected(cleaned)
        dedup_result = deduplicate(accepted, spec["key"], spec["timestamp"])
        result = {
            "name": name,
            "path": path,
            "checksum": checksum,
            "source_count": source_count,
            "accepted": dedup_result.winners,
            "rejected": rejected,
            "duplicates": dedup_result.duplicates,
            "duplicate_count": dedup_result.duplicate_count,
            "unexpected_columns": unexpected,
            "referential_failure_count": 0,
        }
        logger.info(
            "Loaded %s: source=%s accepted=%s rejected=%s duplicates=%s",
            name,
            source_count,
            result["accepted"].count(),
            rejected.count(),
            dedup_result.duplicate_count,
        )
        return result, False
    except Exception:
        ledger.mark_failed(checksum, run_id)
        logger.exception("Failed to process %s", path.name)
        raise


def _apply_referential_integrity(
    results: dict[str, dict[str, Any]]
) -> None:
    customer_ids = results["customers"]["accepted"].select("customer_id").distinct()
    orders = results["orders"]["accepted"]
    order_failures = orders.join(
        customer_ids, "customer_id", "left_anti"
    ).withColumn(
        "_rejection_reasons",
        F.array(F.lit("referential_integrity_customer_missing")),
    )
    order_accepted = orders.join(customer_ids, "customer_id", "left_semi")
    results["orders"]["accepted"] = order_accepted
    results["orders"]["rejected"] = results["orders"]["rejected"].unionByName(
        order_failures, allowMissingColumns=True
    )
    results["orders"]["referential_failure_count"] = order_failures.count()

    order_ids = order_accepted.select("order_id").distinct()
    payments = results["payments"]["accepted"]
    payment_failures = payments.join(
        order_ids, "order_id", "left_anti"
    ).withColumn(
        "_rejection_reasons",
        F.array(F.lit("referential_integrity_order_missing")),
    )
    payment_accepted = payments.join(order_ids, "order_id", "left_semi")
    results["payments"]["accepted"] = payment_accepted
    results["payments"]["rejected"] = results["payments"]["rejected"].unionByName(
        payment_failures, allowMissingColumns=True
    )
    results["payments"]["referential_failure_count"] = payment_failures.count()


def _build_curated_frames(
    results: dict[str, dict[str, Any]]
) -> dict[str, DataFrame]:
    orders, daily_sales, channel_sales, product_sales = transform_orders(
        results["orders"]["accepted"],
        results["customers"]["accepted"],
        results["payments"]["accepted"],
    )
    curated = {
        "curated_orders": _drop_internal(orders),
        "curated_payments": _drop_internal(
            results["payments"]["accepted"]
        ).select(
            "payment_id",
            "order_id",
            "payment_timestamp",
            "payment_amount",
            "payment_status",
            "payment_method",
        ),
        "curated_inventory": _drop_internal(
            results["inventory"]["accepted"]
        ).withColumn("event_date", F.to_date("event_timestamp")),
        "curated_deliveries": _drop_internal(
            results["deliveries"]["accepted"]
        ).withColumn("event_date", F.to_date("event_timestamp")),
        "curated_customers": _drop_internal(
            results["customers"]["accepted"]
        ).select("customer_id", "city", "customer_segment"),
        "curated_stream_events": _drop_internal(
            results["stream"]["accepted"]
        ).withColumn("event_date", F.to_date("event_time")),
        "curated_daily_sales": _drop_internal(daily_sales),
        "curated_channel_sales": _drop_internal(channel_sales),
        "curated_product_sales": _drop_internal(product_sales),
    }
    return curated


def run_pipeline(
    config: ProjectConfig | None = None, force: bool = False
) -> dict[str, Any]:
    config = config or ProjectConfig()
    config.ensure_dirs()
    logger = _configure_logging(config)
    run_id = uuid.uuid4().hex
    start = datetime.now(timezone.utc)
    spark = create_spark_session()
    ledger = IngestionLedger(config.checkpoint_dir / "ingestion_ledger.csv")
    stream_processor = StreamingProcessor(
        config.checkpoint_dir / "stream_checkpoint.json"
    )
    results: dict[str, dict[str, Any]] = {}
    skipped: list[str] = []
    processing_records: list[tuple[Path, str]] = []

    try:
        for name in PROCESSING_ORDER:
            result, was_skipped = _process_dataset(
                spark,
                config,
                ledger,
                name,
                DATASETS[name],
                run_id,
                logger,
                force,
                stream_processor,
            )
            if was_skipped:
                skipped.append(DATASETS[name]["file"])
            else:
                results[name] = result
                processing_records.append((result["path"], result["checksum"]))

        if len(skipped) == len(PROCESSING_ORDER):
            latest_path = config.metrics_dir / "latest.json"
            if not latest_path.exists():
                raise RuntimeError(
                    "All files were skipped but no prior metrics were found."
                )
            metrics = json.loads(latest_path.read_text(encoding="utf-8"))
            metrics.update(
                {
                    "run_id": run_id,
                    "execution_status": "SKIPPED_ALREADY_PROCESSED",
                    "start_time": start.isoformat(),
                    "end_time": datetime.now(timezone.utc).isoformat(),
                    "execution_duration_seconds": (
                        datetime.now(timezone.utc) - start
                    ).total_seconds(),
                    "skipped_files": skipped,
                }
            )
            save_metrics(metrics, config.metrics_dir)
            print_summary(metrics)
            return metrics

        _apply_referential_integrity(results)

        dataset_metrics: dict[str, Any] = {}
        total_input = 0
        accepted_total = 0
        rejected_total = 0
        duplicate_total = 0
        for name in PROCESSING_ORDER:
            item = results[name]
            metric = calculate_dataset_metrics(
                item["source_count"],
                item["accepted"],
                item["rejected"],
                item["duplicate_count"],
                item["referential_failure_count"],
            )
            dataset_metrics[name] = metric.to_dict()
            total_input += metric.total_input_records
            accepted_total += metric.accepted_records
            rejected_total += metric.rejected_records
            duplicate_total += metric.duplicate_records

        curated = _build_curated_frames(results)
        curated_paths = {
            "curated_orders": config.curated_dir / "curated_orders",
            "curated_payments": config.curated_dir / "curated_payments",
            "curated_inventory": config.curated_dir / "curated_inventory",
            "curated_deliveries": config.curated_dir / "curated_deliveries",
            "curated_customers": config.curated_dir / "curated_customers",
            "curated_stream_events": config.curated_dir / "curated_stream_events",
            "curated_daily_sales": config.curated_dir / "curated_daily_sales",
            "curated_channel_sales": config.curated_dir / "curated_channel_sales",
            "curated_product_sales": config.curated_dir / "curated_product_sales",
        }
        partitions = {
            "curated_orders": ["order_date"],
            "curated_inventory": ["event_date"],
            "curated_deliveries": ["event_date"],
            "curated_stream_events": ["event_date"],
        }
        for name, frame in curated.items():
            write_parquet(
                spark,
                frame,
                curated_paths[name],
                partitions.get(name),
            )

        quarantine_paths = {
            "orders": config.quarantine_dir / "orders",
            "payments": config.quarantine_dir / "payments",
            "inventory": config.quarantine_dir / "inventory",
            "deliveries": config.quarantine_dir / "deliveries",
            "customers": config.quarantine_dir / "customers",
            "stream": config.quarantine_dir / "stream",
        }
        for name, path in quarantine_paths.items():
            write_quarantine(spark, results[name]["rejected"], path)

        stream_processor.save_checkpoint(results["stream"]["accepted"])

        end = datetime.now(timezone.utc)
        latest_timestamp_value = _latest_timestamp(
            {name: item["accepted"] for name, item in results.items()},
            {
                "orders": "order_timestamp",
                "payments": "payment_timestamp",
                "inventory": "event_timestamp",
                "deliveries": "event_timestamp",
                "stream": "event_time",
            },
        )
        if latest_timestamp_value and latest_timestamp_value.tzinfo is None:
            latest_timestamp_value = latest_timestamp_value.replace(
                tzinfo=timezone.utc
            )
        source_freshness_seconds = (
            max(0.0, (end - latest_timestamp_value).total_seconds())
            if latest_timestamp_value
            else None
        )
        metrics = {
            "run_id": run_id,
            "execution_status": "SUCCESS",
            "start_time": start.isoformat(),
            "end_time": end.isoformat(),
            "execution_duration_seconds": (end - start).total_seconds(),
            "processing_latency_seconds": (end - start).total_seconds(),
            "source_freshness_seconds": source_freshness_seconds,
            "total_input_records": total_input,
            "accepted_records": accepted_total,
            "rejected_records": rejected_total,
            "duplicate_records": duplicate_total,
            "data_quality_percentage": (
                accepted_total / total_input * 100.0 if total_input else 0.0
            ),
            "curated_datasets_generated": len(curated),
            "quarantine_datasets_generated": len(quarantine_paths),
            "error_summary": [],
            "skipped_files": skipped,
            "schema_drift": {
                name: item["unexpected_columns"]
                for name, item in results.items()
                if item["unexpected_columns"]
            },
            "datasets": dataset_metrics,
        }
        save_metrics(metrics, config.metrics_dir)
        save_run_evidence(
            config.evidence_dir,
            run_id,
            {
                "run_id": run_id,
                "status": "SUCCESS",
                "source_files": [
                    {
                        "dataset": name,
                        "filename": DATASETS[name]["file"],
                        "checksum": results[name]["checksum"],
                    }
                    for name in PROCESSING_ORDER
                ],
                "metrics": metrics,
            },
        )
        for path, checksum in processing_records:
            ledger.mark_completed(checksum, run_id)
        print_summary(metrics)
        return metrics
    except Exception as exc:
        for path, checksum in processing_records:
            ledger.mark_failed(checksum, run_id)
        logger.exception("Pipeline failed")
        raise RuntimeError(f"Pipeline failed: {exc}") from exc
    finally:
        spark.stop()

