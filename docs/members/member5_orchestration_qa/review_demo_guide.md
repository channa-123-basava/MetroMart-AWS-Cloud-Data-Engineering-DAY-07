# Technical Review Demo Guide (Member 5 – Siddiq)

This guide gives you simple, exact commands and talking points to demonstrate the entire MetroMart Day 07 hackathon project during your technical review.

## 1. Confirm Branch Separation (30 seconds)
```bash
git branch -a
git log --oneline -n 12
```
**What to say:**
> "Members 1–4 are cleanly integrated and pushed to `main`. My Member 5 work—orchestration, Step Functions state machine, retry/recovery, quality gates, monitoring, and all 6 failure-injection tests—is implemented separately on `day07/siddiq`, branched from updated `main`, without merging back to `main`."

## 2. Show AWS Readiness & Why Local Simulation Is Used (30 seconds)
```bash
python scripts/verify_aws_readiness.py
```
**What to say:**
> "AWS CLI v2 is installed, but no live AWS credentials are configured locally, so we built a full reproducible local simulation (S3 lake zones, IAM JSON policy evaluation, Glue Catalog mirror, DuckDB Athena-equivalent SQL, Snappy Parquet, Python Step Functions-equivalent orchestrator, and CloudWatch alarms) alongside deployable CloudFormation, Terraform, IAM JSON, Glue PySpark job, Athena SQL, and Step Functions ASL JSON."

## 3. Run the Full End-to-End Pipeline (1 minute)
```bash
python scripts/run_pipeline.py --fresh --export-evidence
```
**What to point out:**
- Preflight validation runs security audit (`PASS`) and verifies all 6 input files.
- Generates **22,000+ orders** and **6,000 stream events** (synthetic data only).
- Batch + stream ingestion land raw files immutably and quarantine bad/malformed events.
- ETL writes Snappy-compressed daily-partitioned Parquet and reconciles `input == accepted + rejected + duplicates`.
- Quality gate blocks analytics unless curated Parquet is readable, reconciled, duplicate-free, and plaintext customer `email` is masked/excluded.
- Glue Catalog registers 6 tables, DuckDB runs 7 Athena-equivalent queries, CloudWatch evaluates 4 alarms, and HTML dashboard + PNG charts are generated (`data_lake/analytics/reports/dashboard.html`).

## 4. Demonstrate Failure + Safe Recovery Live (1 minute)
```bash
python scripts/run_pipeline.py --fresh --run-id demo_rec_01 --fail-at-stage etl_transform
python scripts/run_pipeline.py --resume-run-id demo_rec_01
```
**What to say:**
> "In run 1, ingestion succeeds and raw data is preserved, then ETL fails intentionally. In run 2 with `--resume-run-id`, already-completed stages are skipped from the SQLite checkpoint, ETL resumes safely from the `LANDED` ledger entries, and the pipeline ends with `RECOVERED_SUCCEEDED` and zero duplicates."

## 5. Run All 6 Mandatory Failure-Injection Tests & Full Pytest Suite (1 minute)
```bash
python scripts/run_failure_injection_tests.py
pytest -v tests/
```
**What to explain for each of the 6 tests:**
1. **FI-01 Duplicate Delivery:** Replaying identical files produces `batch_duplicates=5`, `stream_accepted=0`, and exact same order count & net sales.
2. **FI-02 Late-Arriving Event:** 3-day-late event is marked `BACKFILL_WITHIN_LOOKBACK`, 12-day-late event is marked `LATE_BEYOND_LOOKBACK`, watermark does NOT regress, and historical partitions update cleanly.
3. **FI-03 Schema Drift:** Renamed column `unit_price -> price_amt` is quarantined under `reason=SCHEMA_DRIFT/`; additive optional column `promo_code` is accepted as `BACKWARD_COMPATIBLE_ADDITION`.
4. **FI-04 Partial Failure & Recovery:** Fails at `etl_transform` after raw landing, resumes safely, and matches baseline totals exactly.
5. **FI-05 Permission Denial:** `analytics_readonly` role is explicitly denied writing/deleting/reading `raw/` and writing `curated/`, while allowed to read `curated/`.
6. **FI-06 Bad Records:** Missing keys, invalid timestamps, negative quantities/prices, discount > gross, malformed JSON, and unknown event types are quarantined with explicit reasons; counts reconcile cleanly.

## 6. Key Files to Open During Review
- Step Functions ASL: `infra/step_functions/metromart_pipeline.asl.json`
- Python Orchestrator: `src/orchestration/state_machine.py`
- Quality Gates: `src/orchestration/quality_gates.py`
- Failure Classifier: `src/orchestration/failure_classifier.py`
- Glue PySpark Job: `src/etl/glue_pyspark_job.py`
- Analytics Dashboard: `docs/evidence/member4/dashboard.html`
- Execution Report: `docs/evidence/member5/e2e_execution_report.md`
- Failure Test Evidence: `docs/evidence/member5/failure_injection_results.json`
