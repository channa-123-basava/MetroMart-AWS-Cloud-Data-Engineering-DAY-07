# Failure Handling, Retry Policy & Safe Recovery Runbook

## Failure Classification Taxonomy (`src/orchestration/failure_classifier.py`)

| Category | Trigger Exceptions | Retryable? | Remediation |
|---|---|---:|---|
| `TRANSIENT` | `TransientStageError`, `ConnectionError`, `TimeoutError` | Yes (exponential backoff, default `max_retries=2`) | Automated retry; check throttling/network if exhausted |
| `SECURITY_PERMISSION_DENIED` | `PermissionDeniedError`, `PermissionError` | No | Fix IAM role / bucket policy; never retry blindly |
| `SCHEMA_DRIFT` | `SchemaDriftError` | No | Inspect `quarantine/source=<s>/reason=SCHEMA_DRIFT/` and align contract |
| `DATA_QUALITY_GATE` | `QualityGateError` | No | Inspect DQ report, Parquet validity, duplicate keys, PII masking |
| `STORAGE_CONTRACT` | `FileNotFoundError`, `FileExistsError` | No | Verify source delivery path & immutable raw naming |
| `NON_RETRYABLE_ERROR` | Unexpected runtime errors | No | Inspect stage error log, fix root cause, resume run |

## How Restart / Resume Works Safely
1. Every stage completion is persisted atomically into SQLite (`data_lake/metadata/pipeline_runs.db`).
2. If a stage fails (for example `etl_transform` after raw landing completed):
   - The `raw/` zone remains completely untouched (immutable).
   - Pending files remain marked `LANDED` in `ingestion_ledger.db`.
   - `pipeline_runs.db` records `overall_status=FAILED` and `failed_stage=etl_transform`.
   - CloudWatch failure alarm (`MetroMart-PipelineFailureAlarm`) fires with `SuccessfulRunPercentage=0.0`.
3. Resume command:
   ```bash
   python scripts/run_pipeline.py --resume-run-id <FAILED_RUN_ID>
   ```
4. Completed stages (`preflight_validation`, `batch_ingestion`, `stream_ingestion`, `verify_raw_s3`) are loaded from checkpoint and skipped.
5. Execution resumes directly at `etl_transform`, consumes the `LANDED` ledger entries, writes Snappy Parquet atomically, passes both quality gates, updates Glue/Athena/metrics/reports, and marks `overall_status=RECOVERED_SUCCEEDED`.

## Why Duplicate Business Processing Cannot Occur
- **Batch level:** `ingestion_ledger.db` records SHA-256 checksums of every landed/processed file; exact replays are flagged `DUPLICATE_SKIPPED`.
- **Stream level:** `seen_events` table enforces `PRIMARY KEY (source, event_id)`; replayed event IDs are dropped.
- **Curated Parquet level:** Atomic partition upsert sorts by deterministic winner rules and calls `drop_duplicates(subset=[business_key], keep="first")`.
- **Quality gate verification:** `no_duplicate_business_keys` scans every curated Parquet file across all partitions before allowing analytics.
