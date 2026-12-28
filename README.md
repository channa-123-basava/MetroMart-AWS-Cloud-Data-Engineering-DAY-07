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
