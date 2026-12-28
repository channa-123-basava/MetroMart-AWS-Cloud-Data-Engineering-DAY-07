from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


@dataclass(frozen=True)
class DeduplicationResult:
    winners: DataFrame
    duplicates: DataFrame
    duplicate_count: int


def deduplicate(
    df: DataFrame, key_column: str, timestamp_column: str | None = None
) -> DeduplicationResult:
    order_columns = [F.to_json(F.struct(*df.columns)).desc()]
    if timestamp_column:
        order_columns.insert(0, F.col(timestamp_column).desc_nulls_last())
    window = Window.partitionBy(key_column).orderBy(*order_columns)
    ranked = df.withColumn("_dedup_rank", F.row_number().over(window))
    winners = ranked.where(F.col("_dedup_rank") == 1).drop("_dedup_rank")
    duplicates = ranked.where(F.col("_dedup_rank") > 1).drop("_dedup_rank")
    return DeduplicationResult(
        winners=winners,
        duplicates=duplicates,
        duplicate_count=duplicates.count(),
    )

