# MetroMart Day 07 — Member 4 Testing Report

**Contributor:** Nimmanapalli Ukesh Reddy  
**Date:** 28 December 2026  
**Branch:** `day07/ukesh`  
**Shared baseline:** `f64574a` (Members 1–4)  
**Mode:** Local AWS simulation; no live AWS services deployed.

## Execution evidence

- Run ID: `m1to4_20261228T090930Z_5598ae`
- Python 3.13.5; DuckDB 2.0.1; Streamlit 1.62.0.
- Command: `python -m pytest tests -v`
- Result: **19 passed, 0 failed in 16.84 seconds** (14 existing tests + 5 new tests).
- Evidence: [combined_test_results.txt](evidence/member4_ukesh/combined_test_results.txt).

## Individual automated tests

| Test | Assertion | Result |
|---|---|---|
| test_complete_run_and_allowlist | Complete run discovery, excluded unexpected email field, incomplete run excluded | PASS |
| test_empty_quality | No denominator produces no rejection rate | PASS |
| test_filter_and_exact_money | Inclusive date/channel/city selection and decimal monetary totals | PASS |
| test_invalid_date_range | Invalid start/end dates rejected | PASS |
| test_weighted_quality_rate | Weighted rejection rate and count reconciliation | PASS |

## Integrated run

| Metric | Actual result |
|---|---:|
| ETL input records | 76,059 |
| ETL accepted | 75,094 |
| ETL rejected | 189 |
| ETL duplicates | 776 |
| Curated unique orders | 21,274 |
| Curated orders overall net amount (INR) | 345,748,998.49 |
| Sales dashboard non-cancelled order group count | 19,342 |
| Sales dashboard net sales (INR) | 309,094,786.49 |
| Catalog tables | 6/6 |
| Analytical queries | 7 |
| Curated stream events / late events | 5,903 / 293 |
| Plaintext customer email exposed | False |

The overall curated KPI includes accepted orders irrespective of status, while query 01 excludes CANCELLED. The dashboard sums its grouped counts and amounts; these two scopes must not be compared as equal.

## Browser evidence

Capture script recorded six actual local screenshots (03–08); the interactive channel filter changed the count from 19,342 to 11,548. Images 01–02 are labelled rendered evidence from actual CMD outputs, not original screen captures.

- [Screenshots and evidence notes](screenshots/member4/EVIDENCE_README.txt)
- Evidence directory: `docs/screenshots/member4/`
- [Dashboard usage](members/member4_analytics_catalog/interactive_dashboard.md)

## Limitations

- The test suite is the Members 1–4 baseline plus my five new dashboard tests, not Member 5’s full failure-injection suite.
- CloudWatch alerts are simulated; estimated scan reduction uses local file sizes, not billed Athena query bytes.
- Product quantity sorting is only within the revenue-ranked top ten, not an independent top-ten-by-quantity ranking.
- Browser capture confirms rendered tabs and a changed filter count; it is not exhaustive UI or accessibility testing.
