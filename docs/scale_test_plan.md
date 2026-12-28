# Scale Test Plan, Cost Optimisation & Disaster Recovery

## Current Dataset Scale
Generated deterministically with seed `42` in `src/ingestion/data_generator.py`:
- `orders_batch.csv`: 22,000 rows (including duplicates and bad records, yielding 20,000+ unique valid orders)
- `payments_batch.csv`: ~21,300+ rows (includes unmatched payments, unpaid orders, amount mismatches)
- `inventory_events.csv`: ~6,027 rows
- `delivery_events.csv`: ~18,700+ rows (leaving ~10–12% orders without delivery events)
- `customer_master.csv`: ~2,502 rows (synthetic `@example.com` emails)
- `stream_events.json`: 6,000 NDJSON events (includes duplicates, late events, malformed JSON, bad records)

## Scale-Test Plan (1M – 50M Orders on AWS)
1. **Batch scale:** Increase `dataset.order_rows` incrementally (100k → 1M → 10M), shard CSVs by day/store (~128–256 MB compressed chunks).
2. **Glue scaling:** Switch from local single-node runner to AWS Glue 4.0 `G.1X` / `G.2X` workers with autoscaling and Glue Job Bookmarks.
3. **Kinesis scaling:** Shard Kinesis stream by `hash(order_id)` across multiple shards (1 MB/s write per shard).
4. **Parquet sizing:** Target 128 MB–512 MB compacted files per daily partition (`order_date=YYYY-MM-DD`).
5. **Athena cost benchmarks:** Compare `DataScannedInBytes` between raw CSV external tables, unpartitioned Parquet, and daily-partitioned Parquet with column projection (actual local byte-level measurements exported in `docs/evidence/member4/analytics_summary.json`).

## Disaster Recovery Objectives (Extension G)
- **RPO (Recovery Point Objective):** Near-zero for landed raw files (S3 versioning + immutable append-only `raw/` zone; optionally enable Cross-Region Replication to a secondary region).
- **RTO (Recovery Time Objective):** < 30 minutes for curated zone rebuild by replaying raw deliveries through the ETL job (`orders`/`payments`/`events` are deterministically deduplicated, so full rebuild produces identical business totals).
- **Restore Procedure:**
  1. Preserve `raw/` and `metadata/manifest.jsonl` (S3 Bucket Policy denies non-break-glass deletes).
  2. Clear corrupted `curated/` partitions only (never `raw/`).
  3. Reset affected file entries in ledger from `PROCESSED` → `LANDED` and re-run ETL.
  4. Re-register Glue partitions (`MSCK REPAIR TABLE`) and re-run reconciliation queries.
