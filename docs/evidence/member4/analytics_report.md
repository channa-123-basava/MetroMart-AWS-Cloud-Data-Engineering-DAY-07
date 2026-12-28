# MetroMart Day 07 – Analytics & Operations Report

- **Run ID:** `m1to4_20261228T084033Z_b34762`
- **SQL Engine:** `duckdb_athena_equivalent` (Athena-equivalent SQL over Snappy Parquet)
- **Unique Curated Orders:** `21,274`
- **Gross Sales:** INR `365,756,795.51`
- **Net Sales:** INR `345,748,998.49`
- **Curated Stream Events:** `5,903` (Late events detected: `293`)
- **Plaintext Customer Email Exposed:** `False`

## Operational Metrics & CloudWatch Alarms
- **Successful Run %:** `100.0%`
- **Ingestion Latency:** `1.6728s`
- **Rejected Record Rate:** `0.2485%`
- **Any Alarm Firing:** `False`

## Cost Optimisation Evidence (Extension C – Measured Bytes)
- **Raw Orders CSV Size:** `1,879,846` bytes
- **Curated Orders Parquet (All Days):** `1,655,309` bytes (`11.94%` reduction)
- **Single-Day Partition Pruned Parquet:** `79,543` bytes (`95.77%` reduction)

## Executed Athena-Equivalent Queries
- `q01_daily_net_sales_by_channel_city`: `648` rows in `0.0899s` (PII check passed: `True`)
- `q02_top_10_products`: `10` rows in `0.0563s` (PII check passed: `True`)
- `q03_payment_order_reconciliation`: `4` rows in `0.0743s` (PII check passed: `True`)
- `q04_inventory_movement_by_product_location`: `100` rows in `0.0402s` (PII check passed: `True`)
- `q05_delivery_status_ageing_missing`: `33` rows in `0.1275s` (PII check passed: `True`)
- `q06_data_freshness_and_quality_summary`: `6` rows in `0.0209s` (PII check passed: `True`)
- `q07_rolling_5min_event_window`: `50` rows in `0.0359s` (PII check passed: `True`)
