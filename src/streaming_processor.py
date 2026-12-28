import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class StreamingProcessor:
    def __init__(self, checkpoint_path: Path):
        self.checkpoint_path = checkpoint_path
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)

    def load_checkpoint(self) -> dict[str, str | int]:
        if not self.checkpoint_path.exists():
            return {}
        return json.loads(self.checkpoint_path.read_text(encoding="utf-8"))

    def process(self, df: DataFrame) -> DataFrame:
        checkpoint = self.load_checkpoint()
        latest_event = checkpoint.get("latest_event_time")
        offset = F.monotonically_increasing_id()
        result = df.withColumn("_stream_offset", offset)
        late_condition = F.col("ingestion_time") > (
            F.col("event_time") + F.expr("INTERVAL 1 HOUR")
        )
        if latest_event:
            late_condition = late_condition | (
                F.col("event_time") < F.to_timestamp(F.lit(latest_event))
            )
        return result.withColumn("is_late", late_condition)

    def save_checkpoint(self, df: DataFrame) -> None:
        row = df.agg(
            F.max("event_time").alias("latest_event_time"),
            F.max("_stream_offset").alias("latest_offset"),
        ).first()
        checkpoint = {
            "latest_event_time": (
                row["latest_event_time"].isoformat()
                if row["latest_event_time"]
                else None
            ),
            "latest_offset": int(row["latest_offset"] or 0),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        self.checkpoint_path.write_text(
            json.dumps(checkpoint, indent=2), encoding="utf-8"
        )

