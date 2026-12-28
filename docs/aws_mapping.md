# AWS Architecture Mapping

This project is a local simulation. It does not deploy or claim AWS resources.

| Local artifact | Proposed AWS design |
|---|---|
| Raw CSV/JSON files | S3 raw prefix |
| Quarantine CSV | S3 quarantine prefix |
| Curated Parquet | S3 curated prefix |
| Ingestion ledger | DynamoDB table or S3 manifest |
| Stream JSON Lines | Kinesis Data Streams |
| Spark session | AWS Glue or EMR |
| Rotating log | CloudWatch Logs |
| Metrics JSON/CSV | CloudWatch metrics and S3 reports |

An analytics IAM role would receive read-only access to raw and read/write access to curated and report zones. This project only simulates that policy.

