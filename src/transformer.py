from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_orders(
    orders: DataFrame, customers: DataFrame, payments: DataFrame
) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    order_rows = orders.withColumn(
        "gross_amount", F.col("quantity") * F.col("unit_price")
    ).withColumn("net_amount", F.col("gross_amount") - F.col("discount"))
    order_rows = order_rows.withColumn("order_date", F.to_date("order_timestamp"))

    customer_rows = customers.select(
        "customer_id", "city", "customer_segment"
    )
    payment_rows = (
        payments.groupBy("order_id")
        .agg(
            F.sum("payment_amount").alias("payment_amount"),
            F.max("payment_status").alias("payment_status"),
            F.max("payment_method").alias("payment_method"),
        )
    )

    curated_orders = (
        order_rows.join(customer_rows, "customer_id", "left")
        .join(payment_rows, "order_id", "left")
        .drop("_rejection_reasons", "_corrupt_record")
    )

    daily_sales = (
        curated_orders.groupBy("order_date")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("net_amount").alias("net_sales"),
        )
        .withColumn("net_sales", F.round("net_sales", 2))
    )
    channel_sales = (
        curated_orders.groupBy("channel")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("net_amount").alias("net_sales"),
        )
        .withColumn("net_sales", F.round("net_sales", 2))
    )
    product_sales = (
        curated_orders.groupBy("product_id")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("net_amount").alias("net_sales"),
        )
        .withColumn("net_sales", F.round("net_sales", 2))
    )
    return curated_orders, daily_sales, channel_sales, product_sales

