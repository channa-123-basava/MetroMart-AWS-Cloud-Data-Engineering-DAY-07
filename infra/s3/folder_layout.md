# S3 Data Lake Folder & Partition Convention

Bucket: `s3://metromart-datalake-<env>-<region>/` (local mirror: `data_lake/`)

```text
s3://metromart-datalake-dev-ap-south-1/
├── raw/                                         # Immutable raw zone (never overwritten)
│   ├── source=orders/ingest_date=YYYY-MM-DD/run_id=<run_id>/<ts>_orders_batch.csv
│   ├── source=payments/ingest_date=YYYY-MM-DD/run_id=<run_id>/<ts>_payments_batch.csv
│   ├── source=inventory_events/ingest_date=YYYY-MM-DD/run_id=<run_id>/<ts>_inventory_events.csv
│   ├── source=delivery_events/ingest_date=YYYY-MM-DD/run_id=<run_id>/<ts>_delivery_events.csv
│   ├── source=customer_master/ingest_date=YYYY-MM-DD/run_id=<run_id>/<ts>_customer_master.csv
│   └── source=stream_events/ingest_date=YYYY-MM-DD/run_id=<run_id>/<ts>_stream_events.json
├── quarantine/                                  # Malformed, invalid, schema-drift, or out-of-policy records
│   └── source=<source>/ingest_date=YYYY-MM-DD/reason=<reason_code>/<run_id>_rejected.jsonl
├── curated/                                     # Analytics-ready Snappy-compressed Parquet
│   ├── orders/order_date=YYYY-MM-DD/part-*.parquet
│   ├── payments/payment_date=YYYY-MM-DD/part-*.parquet
│   ├── inventory_events/event_date=YYYY-MM-DD/part-*.parquet
│   ├── delivery_events/event_date=YYYY-MM-DD/part-*.parquet
│   ├── stream_events/event_date=YYYY-MM-DD/part-*.parquet
│   └── customer_master/part-*.parquet           # Unpartitioned small dimension; email excluded/masked/hashed
├── metadata/
│   ├── manifest.jsonl                           # File-level arrival & checksum manifest
│   ├── ingestion_ledger.db                      # Durable SQLite ledger (file checksums, event_ids, watermarks)
│   ├── glue_catalog.json                        # Local Glue Data Catalog mirror
│   └── quality_reports/<run_id>_dq_report.json
├── checkpoints/
│   └── stream_events_checkpoint.json            # Durable shard/sequence offset checkpoint
└── analytics/
    ├── athena-results/                          # Athena query result prefix (14-day TTL)
    └── reports/                                 # Generated analytical CSVs, HTML dashboard, PNG charts
```

## Partition Trade-off Rationale
- Daily date partitions (`order_date`, `payment_date`, `event_date`) yield strong partition pruning for time-range Athena queries while keeping partition counts manageable (~27 partitions for a 27-day window instead of 27 × 8 cities × 3 channels = 648 tiny partitions).
- `customer_master` (~2,500 rows) is kept unpartitioned as a single compacted Parquet file to avoid small-file overhead.
