from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _rejection_array(conditions: list[tuple[str, object]]) -> object:
    expressions = [
        F.when(condition, F.lit(reason)).otherwise(F.lit(None))
        for reason, condition in conditions
    ]
    return F.array_compact(F.array(*expressions))


def _add_rejections(df: DataFrame, conditions: list[tuple[str, object]]) -> DataFrame:
    return df.withColumn("_rejection_reasons", _rejection_array(conditions))


def _missing(column: str) -> object:
    return F.col(column).isNull() | (F.trim(F.col(column).cast("string")) == "")


def _malformed(df: DataFrame) -> object:
    return (
        F.col("_corrupt_record").isNotNull()
        if "_corrupt_record" in df.columns
        else F.lit(False)
    )


def _base_metadata(df: DataFrame, run_id: str) -> DataFrame:
    return df.withColumn(
        "_processing_timestamp",
        F.lit(datetime.now(timezone.utc).isoformat()),
    ).withColumn("_run_id", F.lit(run_id))


def clean_orders(df: DataFrame, run_id: str) -> DataFrame:
    channel = F.lower(F.trim(F.col("channel")))
    status = F.upper(F.trim(F.col("order_status")))
    df = df.withColumn(
        "channel",
        F.when(channel.isin("mobile", "app", "mobile_app"), "mobile_app")
        .when(channel.isin("web", "website"), "website")
        .when(channel.isin("store", "physical_store"), "physical_store")
        .when(channel.isin("partner", "delivery_partner"), "delivery_partner")
        .otherwise(channel),
    ).withColumn("order_status", status)
    conditions = [
        ("malformed_record", _malformed(df)),
        ("missing_order_id", _missing("order_id")),
        ("missing_customer_id", _missing("customer_id")),
        ("missing_product_id", _missing("product_id")),
        ("invalid_order_timestamp", F.col("order_timestamp").isNull()),
        ("invalid_quantity", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
        (
            "invalid_unit_price",
            F.col("unit_price").isNull() | (F.col("unit_price") < 0),
        ),
        (
            "invalid_discount",
            F.col("discount").isNull() | (F.col("discount") < 0),
        ),
        (
            "invalid_order_status",
            ~F.col("order_status").isin(
                "CONFIRMED", "PLACED", "SHIPPED", "DELIVERED", "CANCELLED"
            ),
        ),
    ]
    return _base_metadata(_add_rejections(df, conditions), run_id)


def clean_payments(df: DataFrame, run_id: str) -> DataFrame:
    status = F.upper(F.trim(F.col("payment_status")))
    method = F.upper(F.trim(F.col("payment_method")))
    df = df.withColumn("payment_status", status).withColumn("payment_method", method)
    conditions = [
        ("malformed_record", _malformed(df)),
        ("missing_payment_id", _missing("payment_id")),
        ("missing_order_id", _missing("order_id")),
        ("invalid_payment_timestamp", F.col("payment_timestamp").isNull()),
        (
            "invalid_payment_amount",
            F.col("payment_amount").isNull() | (F.col("payment_amount") < 0),
        ),
        (
            "invalid_payment_status",
            ~F.col("payment_status").isin("PENDING", "SUCCESS", "FAILED", "REFUNDED"),
        ),
        (
            "invalid_payment_method",
            ~F.col("payment_method").isin("CARD", "COD", "NET_BANKING", "UPI", "WALLET"),
        ),
    ]
    return _base_metadata(_add_rejections(df, conditions), run_id)


def clean_inventory(df: DataFrame, run_id: str) -> DataFrame:
    event_type = F.upper(F.trim(F.col("event_type")))
    df = df.withColumn("event_type", event_type)
    conditions = [
        ("malformed_record", _malformed(df)),
        ("missing_event_id", _missing("event_id")),
        ("missing_product_id", _missing("product_id")),
        ("missing_location_id", _missing("location_id")),
        ("invalid_event_timestamp", F.col("event_timestamp").isNull()),
        ("invalid_stock_change", F.col("stock_change").isNull()),
        (
            "invalid_event_type",
            ~F.col("event_type").isin("RESTOCK", "SALE_OR_ADJUSTMENT"),
        ),
    ]
    return _base_metadata(_add_rejections(df, conditions), run_id)


def clean_deliveries(df: DataFrame, run_id: str) -> DataFrame:
    status = F.upper(F.trim(F.col("delivery_status")))
    df = df.withColumn("delivery_status", status)
    conditions = [
        ("malformed_record", _malformed(df)),
        ("missing_event_id", _missing("event_id")),
        ("missing_order_id", _missing("order_id")),
        ("invalid_event_timestamp", F.col("event_timestamp").isNull()),
        ("missing_location_id", _missing("location_id")),
        (
            "invalid_delivery_status",
            ~F.col("delivery_status").isin(
                "DELAYED",
                "OUT_FOR_DELIVERY",
                "IN_TRANSIT",
                "RETURNED",
                "PICKED_UP",
                "DELIVERED",
            ),
        ),
    ]
    return _base_metadata(_add_rejections(df, conditions), run_id)


def clean_customers(df: DataFrame, run_id: str) -> DataFrame:
    df = df.withColumn(
        "city", F.initcap(F.trim(F.col("city")))
    ).withColumn(
        "customer_segment", F.initcap(F.trim(F.col("customer_segment")))
    )
    conditions = [
        ("malformed_record", _malformed(df)),
        ("missing_customer_id", _missing("customer_id")),
        ("missing_city", _missing("city")),
        ("missing_customer_segment", _missing("customer_segment")),
        (
            "invalid_customer_segment",
            ~F.col("customer_segment").isin("Regular", "Student", "Premium", "Business"),
        ),
    ]
    return _base_metadata(_add_rejections(df, conditions), run_id)


def clean_stream(df: DataFrame, run_id: str) -> DataFrame:
    event_type = F.upper(F.trim(F.col("event_type")))
    df = df.withColumn("event_type", event_type)
    conditions = [
        ("malformed_record", _malformed(df)),
        ("missing_event_id", _missing("event_id")),
        (
            "invalid_event_type",
            ~F.col("event_type").isin(
                "DELIVERY_UPDATED",
                "PAYMENT_RECEIVED",
                "INVENTORY_UPDATED",
                "ORDER_CREATED",
            ),
        ),
        ("invalid_event_time", F.col("event_time").isNull()),
        ("invalid_ingestion_time", F.col("ingestion_time").isNull()),
        ("missing_payload", F.col("payload").isNull()),
    ]
    return _base_metadata(_add_rejections(df, conditions), run_id)


def split_rejected(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    accepted = df.where(F.size("_rejection_reasons") == 0)
    rejected = df.where(F.size("_rejection_reasons") > 0)
    return accepted, rejected

