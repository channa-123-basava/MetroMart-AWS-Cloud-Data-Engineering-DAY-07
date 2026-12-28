from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


def write_parquet(
    spark: SparkSession,
    df: DataFrame,
    output_path: Path,
    partition_columns: list[str] | None = None,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    writer = (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("compression", "snappy")
    )
    if partition_columns:
        writer = writer.partitionBy(*partition_columns)
    writer.parquet(str(output_path))
    read_back = spark.read.parquet(str(output_path))
    if read_back.count() != df.count():
        raise RuntimeError(f"Parquet read-back failed for {output_path}")

