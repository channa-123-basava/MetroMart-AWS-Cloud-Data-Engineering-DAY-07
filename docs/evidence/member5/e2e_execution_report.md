# MetroMart Day 07 – End-to-End Pipeline Execution Report

- **Run ID:** `mm_20261228T084704Z_397415`
- **Overall Status:** `SUCCEEDED`
- **Start Time:** `2026-12-28T08:47:04.716484+00:00`
- **End Time:** `2026-12-28T08:47:22.553177+00:00`
- **Runtime (s):** `17.8363`
- **Input Records:** `76,059`
- **Accepted Records:** `75,094`
- **Rejected Records:** `189`
- **Duplicate Records:** `776`
- **Retry Count:** `0`
- **Failed Stage:** `None`
- **Error Summary:** `None`

## Business KPIs & Governance
- **Unique Curated Orders:** `21,274`
- **Total Gross Sales:** INR `365,756,795.51`
- **Total Net Sales:** INR `345,748,998.49`
- **Curated Stream Events:** `5,903` (Late: `293`)
- **Plaintext Customer Email Present:** `False`
- **Partition-Pruned Scan Reduction:** `95.77%`

## Stage Execution Breakdown
| Stage | Status | Attempts | Runtime (s) | Error Category |
|---|---|---:|---:|---|
| `preflight_validation` | `SUCCEEDED` | 1 | 8.9598 | `-` |
| `batch_ingestion` | `SUCCEEDED` | 1 | 0.3679 | `-` |
| `stream_ingestion` | `SUCCEEDED` | 1 | 0.3933 | `-` |
| `verify_raw_s3` | `SUCCEEDED` | 1 | 0.0066 | `-` |
| `etl_transform` | `SUCCEEDED` | 1 | 4.015 | `-` |
| `data_quality_gate` | `SUCCEEDED` | 1 | 2.7868 | `-` |
| `glue_catalog` | `SUCCEEDED` | 1 | 0.0729 | `-` |
| `athena_queries` | `SUCCEEDED` | 1 | 0.4756 | `-` |
| `analytics_validation` | `SUCCEEDED` | 1 | 0.0003 | `-` |
| `record_metrics` | `SUCCEEDED` | 1 | 0.0019 | `-` |
| `final_report` | `SUCCEEDED` | 1 | 0.675 | `-` |
