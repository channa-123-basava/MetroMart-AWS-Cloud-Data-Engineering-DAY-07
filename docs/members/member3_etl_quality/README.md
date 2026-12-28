# Member 3 – ETL & Data Quality Engineer

## Responsibilities Implemented
- Production AWS Glue / PySpark ETL job (`src/etl/glue_pyspark_job.py`) using Spark DataFrames, `Window`/`row_number()` deduplication, mixed timestamp parsing, `gross_amount`/`net_amount` math, PII masking/hashing, and Snappy-compressed partitioned Parquet output.
- Reproducible Windows-safe local ETL engine (`src/etl/transformer.py`) using Pandas + PyArrow with identical business rules, incremental ledger-driven loading, atomic partition upsert, deterministic duplicate winner rules, PII email stripping/masking/hashing, and small-file compaction (Extension F).
- Reusable validation & DQ summary reporting (`src/etl/quality_checks.py`) guaranteeing `input_records == accepted_records + rejected_records + duplicate_records`, capturing rejection reason breakdowns, late-event counts, and affected partitions.

## Evidence & Tests
- Unit tests: `tests/test_member3_etl_quality.py`
- Evidence folder: `docs/evidence/member3/` (`dq_report.json`, `parquet_inventory.json`)
