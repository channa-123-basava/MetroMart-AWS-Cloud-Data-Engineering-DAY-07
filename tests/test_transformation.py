from datetime import datetime
from decimal import Decimal

from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.transformer import transform_orders


def test_transform_orders_calculates_amounts(spark):
    orders_schema = StructType(
        [
            StructField("order_id", StringType()),
            StructField("customer_id", StringType()),
            StructField("product_id", StringType()),
            StructField("channel", StringType()),
            StructField("order_timestamp", TimestampType()),
            StructField("quantity", IntegerType()),
            StructField("unit_price", DecimalType(18, 2)),
            StructField("discount", DecimalType(18, 2)),
            StructField("order_status", StringType()),
        ]
    )
    orders = spark.createDataFrame(
        [
            (
                "O1",
                "C1",
                "P1",
                "website",
                datetime(2026, 12, 1),
                2,
                Decimal("10.00"),
                Decimal("3.00"),
                "PLACED",
            )
        ],
        orders_schema,
    )
    customers = spark.createDataFrame(
        [("C1", "Delhi", "Regular", "c1@example.test")],
        ["customer_id", "city", "customer_segment", "email"],
    )
    payments = spark.createDataFrame(
        [
            (
                "PAY1",
                "O1",
                datetime(2026, 12, 1),
                17.0,
                "SUCCESS",
                "CARD",
            )
        ],
        [
            "payment_id",
            "order_id",
            "payment_timestamp",
            "payment_amount",
            "payment_status",
            "payment_method",
        ],
    )
    curated, daily, _, _ = transform_orders(orders, customers, payments)
    row = curated.first()
    assert float(row["gross_amount"]) == 20.0
    assert float(row["net_amount"]) == 17.0
    assert "email" not in curated.columns
    assert daily.first()["net_sales"] == 17.0

