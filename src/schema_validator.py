from dataclasses import dataclass
from typing import Iterable

from pyspark.sql import DataFrame


@dataclass(frozen=True)
class SchemaValidationResult:
    missing_required_columns: tuple[str, ...]
    unexpected_columns: tuple[str, ...]

    @property
    def is_valid(self) -> bool:
        return not self.missing_required_columns


def standardize_column_name(name: str) -> str:
    normalized = "".join(
        char.lower() if char.isalnum() else "_" for char in name.strip()
    )
    while "__" in normalized:
        normalized = normalized.replace("__", "_")
    return normalized.strip("_")


def standardize_columns(df: DataFrame) -> DataFrame:
    for column in df.columns:
        standardized = standardize_column_name(column)
        if standardized != column:
            df = df.withColumnRenamed(column, standardized)
    return df


def validate_schema(
    df: DataFrame, required_columns: Iterable[str]
) -> SchemaValidationResult:
    columns = set(df.columns)
    required = set(required_columns)
    return SchemaValidationResult(
        missing_required_columns=tuple(sorted(required - columns)),
        unexpected_columns=tuple(sorted(columns - required)),
    )

