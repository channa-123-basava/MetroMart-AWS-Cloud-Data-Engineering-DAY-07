# MetroMart – ETL & Data Quality Engineering Pipeline

This project is a local, production-style PySpark ETL and data-quality pipeline for the MetroMart synthetic retail dataset. It does not deploy AWS services. Local folders simulate a data lake and the README maps them to AWS equivalents.

## Architecture

The pipeline loads six raw datasets, validates and cleans them, quarantines rejected records, deduplicates deterministic business keys, applies referential checks, transforms order analytics, and writes curated Parquet outputs. An ingestion ledger prevents repeated file delivery, while a streaming checkpoint supports replay-safe event processing.

```text
raw -> schema validation -> cleaning -> quarantine
                         -> deduplication -> referential checks
                         -> transformation -> curated Parquet
                         -> metrics and logs
```

## Technologies

- Python 3.11
- PySpark 3.5.1
- Apache Spark local mode
- PyArrow
- Pandas
- Pytest
- ReportLab
- Java 8 or Java 17

## Folder Structure

```text
MetroMart_ETL_Data_Quality/
  data/raw/               Original source files
  data/quarantine/        Rejected records
  data/curated/           Curated Parquet datasets
  data/checkpoints/       Ingestion ledger and stream checkpoint
  src/                    Modular pipeline code
  tests/                  Pytest suite
  output/logs/            Rotating application log
  output/metrics/         JSON and CSV metrics
  output/reports/         Generated PDF report
  output/execution_evidence/
  docs/                   Architecture and rules
```

## Installation

1. Install Python 3.11 and Java 8 or Java 17.
2. From the project root:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

3. Set `JAVA_HOME` if Java is not discovered automatically:

```powershell
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-8.0.514.1-hotspot"
```

## Run the Pipeline

```powershell
python run_pipeline.py
```

Use `--force` to reprocess files that are already completed in the ingestion ledger:

```powershell
python run_pipeline.py --force
```

The pipeline prints the execution summary and writes:

- `data/curated/curated_*`
- `data/quarantine/*`
- `data/checkpoints/ingestion_ledger.csv`
- `data/checkpoints/stream_checkpoint.json`
- `output/metrics/latest.json`
- `output/metrics/latest.csv`
- `output/logs/metromart.log`

## Tests and PDF Report

```powershell
python run_tests_and_report.py
```

This command executes pytest, records actual output in `output/execution_evidence/pytest_results.json`, and generates `output/reports/MetroMart_ETL_Data_Quality_Report.pdf`.

The PDF report is generated only when metrics and test evidence are present. It does not fabricate execution results.

## Data Quality Rules

The pipeline records:

- Total input records
- Accepted records
- Rejected records
- Duplicate records
- Missing-field records
- Invalid timestamp records
- Invalid monetary records
- Invalid status records
- Referential-integrity failures
- Data quality percentage

The data quality percentage is `accepted / total input * 100`.

For reconciliation, `accepted + rejected + duplicate = total input`.

## Failure-Injection Scenarios

The test suite covers:

1. Duplicate file delivery
2. Late event detection
3. Schema drift
4. Partial failure and safe restart
5. Bad records and multiple rejection reasons
6. Analytics-role permission simulation

The actual PASS/FAIL evidence is written to `output/execution_evidence/failure_scenario_results.json`.

## AWS Equivalent Architecture

The local implementation maps to:

- Local raw folder -> Amazon S3 raw bucket
- Local checkpoint ledger -> DynamoDB or S3 checkpoint metadata
- Local stream JSON -> Amazon Kinesis Data Streams
- Local Spark -> EMR, Glue, or an on-premises Spark cluster
- Local curated folder -> Amazon S3 curated bucket
- Local logs and metrics -> CloudWatch and S3 reporting

No AWS account or AWS service was deployed by this project.

## Limitations

- Spark runs in local mode.
- The ingestion ledger is a local CSV and is not concurrent-safe.
- Permission simulation is a policy assertion, not an IAM deployment.
- The PDF report depends on actual pipeline and test evidence.

# MetroMart – AWS Cloud Data Engineering Hackathon (Day 07)

AWS Serverless Data Lake, Batch & Streaming Ingestion, PySpark ETL, Glue Data Catalog, Athena Analytics, Data Governance, Orchestration & Failure Recovery prototype for MetroMart.

> **Synthetic data only:** All customer records use synthetic `@example.com` emails treated as sensitive PII (masked and salted SHA-256 hashed in curated analytics). No real credentials or hard-coded AWS keys exist in this repo.

## Team Structure & Branch Layout
| Member | Role | Branch | Core Deliverables |
|---|---|---|---|
| Member 1 | AWS Storage & Security Engineer | `main` | S3 lake layout (`raw/`, `quarantine/`, `curated/`), versioning, KMS & lifecycle configs, least-privilege IAM policies, IAM simulator, CloudFormation & Terraform IaC |
| Member 2 | Data Ingestion Engineer | `main` | Seeded synthetic data generator (22k orders, 6k stream events), data contracts, SQLite ingestion ledger, batch CSV ingestion, Kinesis-equivalent simulator with checkpoints & quarantine |
| Member 3 | ETL & Data Quality Engineer | `main` | AWS Glue / PySpark job (`src/etl/glue_pyspark_job.py`), local PyArrow/Pandas ETL engine, deterministic dedup, `gross_amount`/`net_amount` math, Snappy partitioned Parquet, compaction & DQ reports |
| Member 4 | Cloud Analytics Engineer | `main` | Glue Data Catalog mirror & DDL, 7 Athena SQL queries (+ 5-min window), DuckDB local query engine, CloudWatch alarm simulation, cost reduction evidence, Markdown/HTML dashboard & charts |
| Member 5 | Orchestration & QA Engineer (Siddiq) | `day07/siddiq` | AWS Step Functions ASL state machine, Python orchestrator with retry/backoff & safe resume, pre/post quality gates, failure classifier, SQLite run tracker, Lambda adapters & all 6 failure-injection tests |

## Quick Start (End-to-End from `day07/siddiq`)
```bash
pip install -r requirements.txt
python scripts/verify_aws_readiness.py

# Run complete orchestrated end-to-end pipeline (22,000 orders + 6,000 stream events)
python scripts/run_pipeline.py --fresh --export-evidence

# Demonstrate partial failure and safe resume without duplicates
python scripts/run_pipeline.py --fresh --run-id demo_rec_01 --fail-at-stage etl_transform
python scripts/run_pipeline.py --resume-run-id demo_rec_01

# Run all 6 mandatory failure-injection tests
python scripts/run_failure_injection_tests.py

# Run full pytest suite (Members 1-5)
pytest -v tests/
```

## Documentation
- [Architecture & Partition Strategy](docs/architecture.md)
- [Security, IAM & Data Governance](docs/security_and_governance.md)
- [AWS Deployment Guide](docs/aws_deployment_guide.md)
- [Scale Test Plan, Cost Optimisation & DR](docs/scale_test_plan.md)
- [Known Limitations](docs/known_limitations.md)
- [Member 5 Contribution Report](docs/members/member5_orchestration_qa/README.md)
- [Member 5 Failure-Injection Report](docs/members/member5_orchestration_qa/failure_injection_report.md)
- [Member 5 Technical Review Demo Guide](docs/members/member5_orchestration_qa/review_demo_guide.md)
- Evidence directories: `docs/evidence/member1..5/`
