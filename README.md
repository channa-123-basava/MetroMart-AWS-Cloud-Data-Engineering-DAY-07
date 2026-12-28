# MetroMart – AWS Cloud Data Engineering Hackathon (Day 07)

AWS Serverless Data Lake, Batch & Streaming Ingestion, PySpark ETL, Glue Data Catalog, Athena Analytics, Data Governance & Failure Recovery prototype for MetroMart.

> **Synthetic data only:** All customer records use synthetic `@example.com` emails treated as sensitive PII (masked and salted SHA-256 hashed in curated analytics). No real credentials or hard-coded AWS keys exist in this repo.

## Team Structure (Members 1–4 on `main`)
| Member | Role | Core Deliverables |
|---|---|---|
| Member 1 | AWS Storage & Security Engineer | S3 lake layout (`raw/`, `quarantine/`, `curated/`), versioning, KMS & lifecycle configs, least-privilege IAM policies, IAM simulator, CloudFormation & Terraform IaC |
| Member 2 | Data Ingestion Engineer | Seeded synthetic data generator (22k orders, 6k stream events), data contracts, SQLite ingestion ledger, batch CSV ingestion, Kinesis-equivalent simulator with checkpoints & quarantine |
| Member 3 | ETL & Data Quality Engineer | AWS Glue / PySpark job (`src/etl/glue_pyspark_job.py`), local PyArrow/Pandas ETL engine, deterministic dedup, `gross_amount`/`net_amount` math, Snappy partitioned Parquet, compaction & DQ reports |
| Member 4 | Cloud Analytics Engineer | Glue Data Catalog mirror & DDL, 7 Athena SQL queries (+ 5-min window), DuckDB local query engine, CloudWatch alarm simulation, cost reduction evidence, Markdown/HTML dashboard & charts |

*(Member 5 – Orchestration, Failure Handling, Quality Gates & 6 Failure-Injection Tests – is implemented separately on branch `day07/siddiq`.)*

## Quick Start (Local Reproducible Simulation)
```bash
pip install -r requirements.txt
python scripts/verify_aws_readiness.py
pytest -v tests/
python scripts/run_members_1_to_4.py --fresh --export-evidence
```

## Documentation
- [Architecture & Partition Strategy](docs/architecture.md)
- [Security, IAM & Data Governance](docs/security_and_governance.md)
- [AWS Deployment Guide](docs/aws_deployment_guide.md)
- [Scale Test Plan, Cost Optimisation & DR](docs/scale_test_plan.md)
- [Known Limitations](docs/known_limitations.md)
- Member folders: `docs/members/member1_storage_security/`, `member2_ingestion/`, `member3_etl_quality/`, `member4_analytics_catalog/`
- Generated evidence: `docs/evidence/member1..4/`
