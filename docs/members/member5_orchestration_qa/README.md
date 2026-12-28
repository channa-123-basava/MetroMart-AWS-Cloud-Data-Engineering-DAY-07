# Member 5 – Orchestration & QA Engineer (Siddiq)

Branch: `day07/siddiq` (branched cleanly from updated `main` containing Members 1–4; **not** merged back into `main`).

## Core Deliverables
1. **AWS Step Functions Standard Workflow ASL:** `infra/step_functions/metromart_pipeline.asl.json` (18 states, retries with exponential backoff, Catch handlers, Choice quality gate, SNS failure notification).
2. **Local Step Functions-Equivalent Orchestrator:** `src/orchestration/state_machine.py` (no unsupported Step Functions Local required). Executes the exact 11-stage DAG with stage checkpoints and safe `--resume-run-id` recovery.
3. **Failure Classification & Retry Policy:** `src/orchestration/failure_classifier.py` (distinguishes retryable `TRANSIENT` failures from non-retryable `SECURITY_PERMISSION_DENIED`, `SCHEMA_DRIFT`, `DATA_QUALITY_GATE`, `STORAGE_CONTRACT`).
4. **Pre-Analytics & Post-Analytics Quality Gates:** `src/orchestration/quality_gates.py` (curated outputs exist, Parquet files readable, zero duplicate business keys, rejection report exists, `input == accepted + rejected + duplicates`, plaintext customer email excluded/masked, 6 Glue tables registered, 7 Athena-equivalent queries succeeded, KPI sanity).
5. **Run Tracker & Monitoring:** `src/orchestration/run_tracker.py` (SQLite + JSON execution history tracking run ID, start/end, stage statuses, attempts, runtime, input/accepted/rejected/duplicate/retry counts, error summary, overall status).
6. **AWS Lambda Task Adapters:** `src/orchestration/lambda_handlers.py`.
7. **CLIs & Verification:** `scripts/run_pipeline.py`, `scripts/run_failure_injection_tests.py`.
8. **Tests:** `tests/test_member5_orchestration.py`, `tests/test_member5_failure_injection.py`.

## Actual End-to-End Execution Metrics (`mm_20261228T084704Z_397415`)
- **Overall Status:** `SUCCEEDED`
- **Runtime:** `17.8363s`
- **Records:** `76,059` input | `75,094` accepted | `189` rejected | `776` duplicates (`75,094 + 189 + 776 = 76,059`)
- **Retries:** `0`
- **Unique Curated Orders:** `21,274` | **Net Sales:** INR `345,748,998.49`
- **Stream Events Curated:** `5,903` (Late events: `293`)
- **Plaintext Email Exposed:** `False`
- **Partition-Pruned Scan Reduction:** `95.77%`

## Documentation & Evidence
- [Workflow & Recovery Diagram](workflow_diagram.md)
- [Failure Handling & Recovery Runbook](failure_handling_and_recovery.md)
- [6 Failure-Injection Tests Report](failure_injection_report.md)
- [Technical Review Demo Guide](review_demo_guide.md)
- Evidence directory: `docs/evidence/member5/` (`e2e_execution_report.json`, `e2e_execution_report.md`, `pipeline_metrics_summary.json`, `failure_injection_results.json`, `failure_injection_01..06_*.json`, verbatim logs `pipeline_run_log.txt`, `failure_tests_log.txt`, `pytest_member5_log.txt`).
