# MetroMart Architecture

## Data Flow

1. `run_pipeline.py` creates a Spark session and run ID.
2. `data_loader.py` reads explicit CSV schemas and JSON Lines.
3. `schema_validator.py` detects required-column and unexpected-column drift.
4. `data_cleaner.py` standardizes values and attaches rejection reasons.
5. `deduplicator.py` deterministically keeps the latest valid record.
6. Referential checks join customers and orders.
7. `transformer.py` calculates gross/net amounts and sales aggregates.
8. `parquet_writer.py` writes validated Parquet outputs.
9. `quarantine_manager.py` writes rejected records.
10. `reporting.py` writes metrics and execution evidence.

## Local-to-AWS Mapping

| Local component | AWS equivalent |
|---|---|
| `data/raw` | S3 raw zone |
| `data/quarantine` | S3 quarantine zone |
| `data/curated` | S3 curated zone |
| `data/checkpoints` | DynamoDB/S3 checkpoint metadata |
| `stream_events.json` | Kinesis Data Streams |
| PySpark local mode | EMR or AWS Glue |
| `output/logs` | CloudWatch Logs |
| `output/metrics` | CloudWatch metrics/S3 reports |

