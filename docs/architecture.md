# MetroMart Architecture

## Data Flow

1. `run_pipeline.py` creates a Spark session and run ID.
2. `data_loader.py` reads explicit CSV schemas and JSON Lines.
3. `schema_validator.py` detects required-column and unexpected-column drift.
4. `data_cleaner.py` standardizes values and attaches rejection reasons.
5. `deduplicator.py` deterministically keeps the latest valid record.
6. Referential checks join customers and orders.
7. `transformer.py` calculates gross/net amounts and sales aggregates.
8. `parquet_writer.py` writes validated Parquet outputs.
9. `quarantine_manager.py` writes rejected records.
10. `reporting.py` writes metrics and execution evidence.

## Local-to-AWS Mapping

| Local component | AWS equivalent |
|---|---|
| `data/raw` | S3 raw zone |
| `data/quarantine` | S3 quarantine zone |
| `data/curated` | S3 curated zone |
| `data/checkpoints` | DynamoDB/S3 checkpoint metadata |
| `stream_events.json` | Kinesis Data Streams |
| PySpark local mode | EMR or AWS Glue |
| `output/logs` | CloudWatch Logs |
| `output/metrics` | CloudWatch metrics/S3 reports |

# MetroMart Day 07 – Cloud Data Lake Architecture

## AWS Reference Architecture

```mermaid
flowchart LR
    subgraph Sources["Source Systems (Synthetic)"]
        CSV["Daily Batch CSVs\norders, payments, inventory,\ndelivery, customer_master"]
        EVT["Event Feed\nstream_events.json"]
    end

    subgraph Ingestion["Member 2 – Ingestion Layer"]
        BATCH["Batch Ingestion\n(SHA-256 + Contract Check)"]
        KIN["Amazon Kinesis / Simulator\n(Checkpoint + Event IDs)"]
        LEDGER["Ingestion Ledger\n(SQLite / DynamoDB pattern)"]
    end

    subgraph Storage["Member 1 – Amazon S3 Data Lake (KMS + Versioned)"]
        RAW["raw/\nImmutable Source Deliveries"]
        QUAR["quarantine/\nMalformed, Bad & Drift Records"]
        CUR["curated/\nSnappy Parquet (Partitioned)"]
        META["metadata/ & checkpoints/"]
    end

    subgraph Processing["Member 3 – ETL & Quality"]
        GLUE["AWS Glue / PySpark\n(Local: PyArrow/Pandas mirror)"]
        DQ["DQ Validation & Dedup\n(Deterministic Winner Rules)"]
    end

    subgraph Analytics["Member 4 – Catalog, SQL & Monitoring"]
        CAT["AWS Glue Data Catalog\n(Hive Partitions)"]
        ATH["Amazon Athena SQL\n(Local: DuckDB)"]
        CW["CloudWatch Metrics & Alarms\n(Report + HTML Dashboard)"]
    end

    CSV --> BATCH
    EVT --> KIN
    BATCH --> RAW
    BATCH --> QUAR
    BATCH --> LEDGER
    KIN --> RAW
    KIN --> QUAR
    KIN --> LEDGER
    RAW --> GLUE
    GLUE --> DQ
    DQ --> CUR
    DQ --> QUAR
    DQ --> META
    CUR --> CAT
    CAT --> ATH
    DQ --> CW
    ATH --> CW
```

## Zone Layout & Partition Rationale

| Zone | Path Pattern | Format | Mutable? | Purpose |
|---|---|---|---|---|
| Raw | `raw/source=<s>/ingest_date=YYYY-MM-DD/run_id=<id>/<ts>_<file>` | CSV / NDJSON | No (append-only) | Auditability & disaster reprocessing |
| Quarantine | `quarantine/source=<s>/ingest_date=YYYY-MM-DD/reason=<r>/` | JSONL / CSV | No | Isolate malformed JSON, bad records & schema drift |
| Curated | `curated/<dataset>/<date_col>=YYYY-MM-DD/part-00000.parquet` | Snappy Parquet | Atomic partition upsert | Analytics-ready, compacted, deduplicated |
| Metadata | `metadata/` | JSONL / SQLite / JSON | Append/versioned | Manifest, ingestion ledger, Glue mirror, DQ reports |
| Checkpoints | `checkpoints/` | JSON | Atomic replace | Durable stream shard/sequence offset |
| Analytics | `analytics/athena-results/`, `analytics/reports/` | CSV / HTML / PNG | Disposable (14d TTL) | Athena query results & dashboards |

### Partition Trade-off
- Daily date partitions (`order_date`, `payment_date`, `event_date`) yield strong partition pruning (~27 partitions over a 27-day window) without creating hundreds of tiny files (e.g., partitioning by `date × city × channel` would yield ~648 small files for 22k orders).
- Small dimension table `customer_master` (~2,500 rows) is stored unpartitioned in a single compacted Parquet file.
- Small-file mitigation (Advanced Extension F) is implemented via `compact_curated_dataset()` in [transformer.py](file:///src/etl/transformer.py).

## Deterministic Deduplication Winner Rules

| Entity | Business Key | Deterministic Winner Rule |
|---|---|---|
| `orders` | `order_id` | Latest `order_timestamp`, then latest `ingestion_time`, then highest `row_hash` |
| `payments` | `payment_id` | Latest `payment_timestamp`, then highest status priority (`SETTLED` > `REFUNDED` > `PENDING` > `FAILED`), then latest `ingestion_time`, then highest `row_hash` |
| `inventory_events` | `event_id` | Latest `event_timestamp`, then latest `ingestion_time`, then highest `row_hash` |
| `delivery_events` | `event_id` | Latest `event_timestamp`, then latest `ingestion_time`, then highest `row_hash` |
| `customer_master` | `customer_id` | Latest `ingestion_time`, then highest `row_hash` |
| `stream_events` | `event_id` | Earliest accepted `ingestion_time` (first valid arrival wins; replays are dropped) |

## Late-Arriving Event Policy
- **Within lookback window (`<= 7 days` older than high watermark):** Accepted, tagged `is_late_event=true` and `late_policy=BACKFILL_WITHIN_LOOKBACK`, and merged atomically into the affected historical date partition without reloading the full lake.
- **Beyond lookback window (`> 7 days`):** Tagged `LATE_BEYOND_LOOKBACK` so operations teams can review historical partition restatements explicitly.
