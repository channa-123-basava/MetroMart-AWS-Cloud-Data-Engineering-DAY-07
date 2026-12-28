# Member 5 – AWS Step Functions Workflow & Recovery Diagram

## End-to-End Orchestration DAG (`infra/step_functions/metromart_pipeline.asl.json` & `src/orchestration/state_machine.py`)

```mermaid
flowchart TD
    START([START]) --> GEN[Generate Run ID]
    GEN --> PRE[Preflight Validation\nAWS check + IAM audit + Input check]
    PRE --> BATCH[Member 2: Batch Ingestion\nSHA-256 + Schema Contract]
    BATCH --> STREAM[Member 2: Stream Ingestion\nCheckpoints + Dedup + Late Events]
    STREAM --> VRAW[Verify Raw S3 Data]
    VRAW --> ETL[Member 3: Glue / PySpark ETL\nLocal: PyArrow/Pandas Parquet]
    ETL --> DQG{Data Quality Gate\nExists / Readable / Reconciled\nNo Dups / PII Masked}
    DQG -- PASS --> CAT[Member 4: Glue Data Catalog]
    CAT --> ATH[Member 4: Athena SQL Queries\nDuckDB Local Equivalent]
    ATH --> AVAL{Analytics Validation\n6+ Queries / Glue Tables / PII Clean}
    AVAL -- PASS --> MET[Record Metrics & Alarms\nCloudWatch + Run Tracker]
    MET --> REP[Generate Final Report\nJSON / MD / HTML / Charts]
    REP --> OK([SUCCEEDED])

    PRE -. error .-> ERR[Classify Failure\nTransient vs Permanent]
    BATCH -. error .-> ERR
    STREAM -. error .-> ERR
    VRAW -. error .-> ERR
    ETL -. error .-> ERR
    CAT -. error .-> ERR
    ATH -. error .-> ERR
    MET -. error .-> ERR
    DQG -- FAIL --> QFAIL([QualityGateFailed])
    AVAL -- FAIL --> QFAIL

    ERR --> RETRY{Retryable &\nattempts <= max_retries?}
    RETRY -- YES --> BACKOFF[Exponential Backoff\n& Retry Stage]
    RETRY -- NO --> PRESERVE[Preserve Raw Zone\nPersist Stage Checkpoint\nEmit CloudWatch Failure Alarm]
    PRESERVE --> FAIL([FAILED - Safe to Resume])
    FAIL -. fix root cause\n--resume-run-id .-> RESUME([Resume From Failed Stage])
    RESUME --> ETL
```
