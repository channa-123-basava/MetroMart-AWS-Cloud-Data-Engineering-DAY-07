from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from .schema_validator import standardize_columns


def _metadata_columns(
    source_path: Path,
    source_dataset: str,
    run_id: str,
    checksum: str,
    file_size: int,
) -> dict[str, str | int]:
    return {
        "_source_file": source_path.name,
        "_source_dataset": source_dataset,
        "_run_id": run_id,
        "_source_checksum": checksum,
        "_source_size": file_size,
    }


def _add_metadata(df: DataFrame, metadata: dict[str, str | int]) -> DataFrame:
    for name, value in metadata.items():
        df = df.withColumn(name, F.lit(value))
    return df


def _read_header(spark: SparkSession, path: Path) -> list[str]:
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .csv(str(path))
        .columns
    )


def load_csv(
    spark: SparkSession,
    path: Path,
    schema: StructType,
    required_columns: list[str],
    source_dataset: str,
    run_id: str,
    checksum: str,
) -> tuple[DataFrame, list[str]]:
    header_columns = _read_header(spark, path)
    unexpected = sorted(set(header_columns) - set(required_columns))
    df = (
        spark.read.schema(schema)
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss'Z'")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(str(path))
    )
    df = standardize_columns(df)
    for column in required_columns:
        if column not in df.columns:
            df = df.withColumn(column, F.lit(None).cast(schema[column].dataType))
    metadata = _metadata_columns(
        path, source_dataset, run_id, checksum, path.stat().st_size
    )
    df = _add_metadata(df, metadata)
    df = df.withColumn("_schema_drift", F.lit(",".join(unexpected)))
    return df, unexpected


def load_json_lines(
    spark: SparkSession,
    path: Path,
    schema: StructType,
    required_columns: list[str],
    source_dataset: str,
    run_id: str,
    checksum: str,
) -> tuple[DataFrame, list[str]]:
    df = (
        spark.read.schema(schema)
        .option("mode", "PERMISSIVE")
        .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss'Z'")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(str(path))
    )
    df = standardize_columns(df)
    for column in required_columns:
        if column not in df.columns:
            df = df.withColumn(column, F.lit(None).cast(schema[column].dataType))
    metadata = _metadata_columns(
        path, source_dataset, run_id, checksum, path.stat().st_size
    )
    df = _add_metadata(df, metadata)
    df = df.withColumn("_schema_drift", F.lit(""))
    return df, []

