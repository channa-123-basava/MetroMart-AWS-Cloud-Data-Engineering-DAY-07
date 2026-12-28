# MetroMart Day 07 – End-to-End Pipeline Execution Report

- **Run ID:** `mm_20261228T085917Z_cecfe7`
- **Overall Status:** `SUCCEEDED`
- **Start Time:** `2026-12-28T08:59:17.327092+00:00`
- **End Time:** `2026-12-28T08:59:42.634644+00:00`
- **Runtime (s):** `25.3075`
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
| `preflight_validation` | `SUCCEEDED` | 1 | 8.9964 | `-` |
| `batch_ingestion` | `SUCCEEDED` | 1 | 0.5213 | `-` |
| `stream_ingestion` | `SUCCEEDED` | 1 | 0.6873 | `-` |
| `verify_raw_s3` | `SUCCEEDED` | 1 | 0.0112 | `-` |
| `etl_transform` | `SUCCEEDED` | 1 | 10.0218 | `-` |
| `data_quality_gate` | `SUCCEEDED` | 1 | 3.0675 | `-` |
| `glue_catalog` | `SUCCEEDED` | 1 | 0.0891 | `-` |
| `athena_queries` | `SUCCEEDED` | 1 | 0.6965 | `-` |
| `analytics_validation` | `SUCCEEDED` | 1 | 0.0005 | `-` |
| `record_metrics` | `SUCCEEDED` | 1 | 0.0025 | `-` |
| `final_report` | `SUCCEEDED` | 1 | 1.1055 | `-` |
