from datetime import datetime

from src.deduplicator import deduplicate


def test_deduplicate_prefers_latest_record(spark):
    rows = [
        ("O1", datetime(2026, 1, 1), "old"),
        ("O1", datetime(2026, 1, 2), "new"),
        ("O2", datetime(2026, 1, 1), "only"),
    ]
    df = spark.createDataFrame(rows, ["order_id", "timestamp", "value"])
    result = deduplicate(df, "order_id", "timestamp")
    assert result.duplicate_count == 1
    winners = {row["order_id"]: row["value"] for row in result.winners.collect()}
    assert winners == {"O1": "new", "O2": "only"}

