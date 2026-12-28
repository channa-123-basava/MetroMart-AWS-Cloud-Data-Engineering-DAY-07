# Member 5 – Six Mandatory Failure-Injection Tests Report

Executed via `python scripts/run_failure_injection_tests.py` against isolated temporary data lakes (`docs/evidence/member5/failure_injection_results.json`).

**Overall Result:** `6/6 PASSED` (`all_passed: true`)

| Test ID | Scenario | Outcome | Key Evidence |
|---|---|---|---|
| `FI-01` | Duplicate Delivery | **PASS** | Run 2 detected `5` duplicate batch files and `0` new stream events; `unique_orders` remained `283 == 283`, `net_sales` remained `4,581,678.33 == 4,581,678.33`, `stream_events` remained `133 == 133`. |
| `FI-02` | Late-Arriving Event | **PASS** | Watermark preserved with zero regression (`2026-12-27T23:39:53+00:00`); `2` late events detected (`1` `BACKFILL_WITHIN_LOOKBACK`, `1` `LATE_BEYOND_LOOKBACK`); updated historical partitions `['event_date=2026-12-15', 'event_date=2026-12-24']`. |
| `FI-03` | Schema Drift & Evolution | **PASS** | Breaking drift (`unit_price` renamed to `price_amt`) quarantined (`QUARANTINED_SCHEMA_DRIFT`, 1 quarantined file); backward-compatible evolution (`promo_code` optional + undeclared `campaign_tag`) accepted as `BACKWARD_COMPATIBLE_ADDITION`. |
| `FI-04` | Partial Failure & Recovery | **PASS** | Initial run intentionally failed at `etl_transform` (`raw_files=6`, `curated_parquet=0`, status `FAILED`); resumed run completed `RECOVERED_SUCCEEDED` skipping ingestion stages and matched baseline totals exactly (`283` orders, `4,581,678.33` net sales). |
| `FI-05` | Permission Denial | **PASS** | `analytics_readonly` explicitly denied `s3:PutObject` on `raw/`, `s3:DeleteObject` on `raw/`, `s3:PutObject` on `curated/`, and `s3:GetObject` on `raw/` via real `infra/iam/*.json` + bucket policy; `s3:GetObject` on `curated/` succeeded. |
| `FI-06` | Bad Records Quarantine | **PASS** | Orders: `input=6, accepted=1, rejected=5, reconciled=true` (`MISSING_MANDATORY_KEY`, `INVALID_TIMESTAMP`, `INVALID_QUANTITY`, `INVALID_UNIT_PRICE`, `DISCOUNT_EXCEEDS_GROSS`); valid order curated with `net_amount=950.0`. Stream: `input=5, accepted=1, rejected=4, reconciled=true`. |

See individual JSON evidence files in `docs/evidence/member5/failure_injection_01..06_*.json` and verbatim console output in `docs/evidence/member5/failure_tests_log.txt`.
