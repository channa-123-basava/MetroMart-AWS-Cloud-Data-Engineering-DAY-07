"""AWS Glue 4.0 / PySpark ETL Job for MetroMart Day 07 Data Lake.

Ready to run in AWS Glue Studio / Glue Job or on Linux/EMR via `spark-submit`.
NOTE: On Windows without HADOOP_HOME/winutils.exe, Spark cannot write Parquet locally;
use `src/etl/transformer.py` (local_pyarrow engine) for Windows local execution.

Usage on AWS Glue / Linux Spark:
    spark-submit src/etl/glue_pyspark_job.py \
        --raw-bucket s3://metromart-datalake-dev-ap-south-1/raw \
        --curated-bucket s3://metromart-datalake-dev-ap-south-1/curated \
        --quarantine-bucket s3://metromart-datalake-dev-ap-south-1/quarantine \
        --run-id run_20261228_001
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def build_spark_session(app_name: str = "MetroMart-Day07-Glue-ETL") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def standardise_channel(col: F.Column) -> F.Column:
    c = F.lower(F.trim(col))
    return (
        F.when(c.isin("web", "website", "online", "ecom"), F.lit("WEB"))
        .when(c.isin("app", "mobile", "mobile_app", "ios", "android"), F.lit("MOBILE_APP"))
        .when(c.isin("store", "pos", "retail", "physical_store"), F.lit("STORE"))
        .otherwise(F.lit(None))
    )


def standardise_order_status(col: F.Column) -> F.Column:
    s = F.lower(F.trim(col))
    return (
        F.when(s.isin("placed", "new"), F.lit("PLACED"))
        .when(s == "confirmed", F.lit("CONFIRMED"))
        .when(s.isin("shipped", "dispatched"), F.lit("SHIPPED"))
        .when(s.isin("delivered", "completed"), F.lit("DELIVERED"))
        .when(s.isin("cancelled", "canceled", "cancel"), F.lit("CANCELLED"))
        .when(s == "returned", F.lit("RETURNED"))
        .otherwise(F.lit(None))
    )


def parse_mixed_ts(col: F.Column) -> F.Column:
    raw = F.trim(col)
    return F.coalesce(
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        F.to_timestamp(raw, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(raw, "dd/MM/yyyy HH:mm:ss"),
        F.to_timestamp(raw, "MM-dd-yyyy HH:mm:ss"),
        F.to_timestamp(raw),
    )


def transform_orders_spark(df: DataFrame, run_id: str) -> tuple[DataFrame, DataFrame]:
    enriched = (
        df.withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("channel_std", standardise_channel(F.col("channel")))
        .withColumn("order_status_std", standardise_order_status(F.col("order_status")))
        .withColumn("order_ts", parse_mixed_ts(F.col("order_timestamp")))
        .withColumn("qty_num", F.col("quantity").cast("int"))
        .withColumn("price_num", F.col("unit_price").cast("double"))
        .withColumn("disc_num", F.col("discount").cast("double"))
        .withColumn("gross_amount", F.round(F.col("qty_num") * F.col("price_num"), 2))
        .withColumn("net_amount", F.round(F.col("gross_amount") - F.col("disc_num"), 2))
    )

    reject_reason = (
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("MISSING_MANDATORY_KEY"))
        .when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("MISSING_MANDATORY_KEY"))
        .when(F.col("product_id").isNull() | (F.col("product_id") == ""), F.lit("MISSING_MANDATORY_KEY"))
        .when(F.col("channel_std").isNull(), F.lit("INVALID_CHANNEL"))
        .when(F.col("order_status_std").isNull(), F.lit("INVALID_ORDER_STATUS"))
        .when(F.col("order_ts").isNull(), F.lit("INVALID_TIMESTAMP"))
        .when(F.col("qty_num").isNull() | (F.col("qty_num") <= 0), F.lit("INVALID_QUANTITY"))
        .when(F.col("price_num").isNull() | (F.col("price_num") < 0), F.lit("INVALID_UNIT_PRICE"))
        .when(F.col("disc_num").isNull() | (F.col("disc_num") < 0), F.lit("INVALID_DISCOUNT"))
        .when(F.col("disc_num") > F.col("gross_amount"), F.lit("DISCOUNT_EXCEEDS_GROSS"))
        .otherwise(F.lit(None))
    )

    tagged = enriched.withColumn("reject_reason", reject_reason)
    rejected = tagged.filter(F.col("reject_reason").isNotNull()).withColumn("run_id", F.lit(run_id))

    valid_pre = tagged.filter(F.col("reject_reason").isNull())
    win = Window.partitionBy("order_id").orderBy(F.col("order_ts").desc(), F.col("order_status_std").asc())
    valid_dedup = (
        valid_pre.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id",
            "customer_id",
            "product_id",
            F.col("channel_std").alias("channel"),
            F.col("order_ts").alias("order_timestamp"),
            F.date_format(F.col("order_ts"), "yyyy-MM-dd").alias("order_date"),
            F.col("qty_num").alias("quantity"),
            F.round(F.col("price_num"), 2).alias("unit_price"),
            F.round(F.col("disc_num"), 2).alias("discount"),
            "gross_amount",
            "net_amount",
            F.col("order_status_std").alias("order_status"),
            F.lit(run_id).alias("run_id"),
        )
    )
    return valid_dedup, rejected


def transform_customers_spark(df: DataFrame, run_id: str, pii_salt: str) -> tuple[DataFrame, DataFrame]:
    email_regex = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
    tagged = (
        df.withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("city", F.initcap(F.trim(F.col("city"))))
        .withColumn("customer_segment", F.upper(F.trim(F.col("customer_segment"))))
        .withColumn("email_clean", F.lower(F.trim(F.col("email"))))
        .withColumn(
            "reject_reason",
            F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("MISSING_MANDATORY_KEY"))
            .when(~F.col("email_clean").rlike(email_regex), F.lit("INVALID_EMAIL"))
            .otherwise(F.lit(None)),
        )
    )
    rejected = tagged.filter(F.col("reject_reason").isNotNull()).withColumn("run_id", F.lit(run_id))
    valid = (
        tagged.filter(F.col("reject_reason").isNull())
        .dropDuplicates(["customer_id"])
        .select(
            "customer_id",
            "city",
            "customer_segment",
            F.concat(F.substring("email_clean", 1, 1), F.lit("***@"), F.split("email_clean", "@").getItem(1)).alias("email_masked"),
            F.sha2(F.concat(F.lit(f"{pii_salt}:"), F.col("email_clean")), 256).alias("email_hash"),
            F.lit(run_id).alias("run_id"),
        )
    )
    return valid, rejected


def main() -> None:
    parser = argparse.ArgumentParser(description="MetroMart AWS Glue / PySpark ETL job")
    parser.add_argument("--raw-bucket", required=True)
    parser.add_argument("--curated-bucket", required=True)
    parser.add_argument("--quarantine-bucket", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    spark = build_spark_session()
    pii_salt = os.environ.get("METROMART_PII_SALT", "metromart-synthetic-demo-salt-v1")

    orders_raw = spark.read.option("header", True).csv(f"{args.raw_bucket}/source=orders/")
    orders_ok, orders_bad = transform_orders_spark(orders_raw, args.run_id)
    orders_ok.write.mode("overwrite").partitionBy("order_date").parquet(f"{args.curated_bucket}/orders/")
    orders_bad.write.mode("append").json(f"{args.quarantine_bucket}/source=orders/run_id={args.run_id}/")

    customers_raw = spark.read.option("header", True).csv(f"{args.raw_bucket}/source=customer_master/")
    cust_ok, cust_bad = transform_customers_spark(customers_raw, args.run_id, pii_salt)
    cust_ok.coalesce(1).write.mode("overwrite").parquet(f"{args.curated_bucket}/customer_master/")
    cust_bad.write.mode("append").json(f"{args.quarantine_bucket}/source=customer_master/run_id={args.run_id}/")

    spark.stop()


if __name__ == "__main__":
    main()
