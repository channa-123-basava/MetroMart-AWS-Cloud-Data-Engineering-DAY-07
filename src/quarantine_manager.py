from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def write_quarantine(
    spark: SparkSession, df: DataFrame, output_path: Path
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if "_rejection_reasons" in df.columns:
        df = df.withColumn(
            "_rejection_reasons",
            F.concat_ws("|", F.col("_rejection_reasons")),
        )
    if "payload" in df.columns:
        df = df.withColumn("payload", F.to_json("payload"))
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(str(output_path))
    )
    read_back = spark.read.option("header", "true").csv(str(output_path))
    if read_back.count() != df.count():
        raise RuntimeError(f"Quarantine read-back failed for {output_path}")

