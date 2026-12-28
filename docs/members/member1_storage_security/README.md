# Member 1 – AWS Storage & Security Engineer

## Responsibilities Implemented
- Designed distinct `raw/`, `quarantine/`, `curated/`, `metadata/`, `checkpoints/`, and `analytics/` zones (`infra/s3/folder_layout.md`).
- Built `LocalS3Lake` (`src/storage/data_lake.py`) enforcing raw immutability, object versioning, SHA-256 checksums, JSONL arrival manifests, encryption metadata (`aws:kms`), and public-access blocking.
- Authored least-privilege IAM policies (`infra/iam/`) for `ingestion`, `transformation`, and `analytics_readonly`, plus bucket policy, trust policies, KMS key policy (`infra/kms/kms_key_policy.json`), and S3 lifecycle policy (`infra/s3/lifecycle_policy.json`).
- Built `IAMPolicySimulator` (`src/storage/iam_simulator.py`) that parses the actual JSON policies and proves `analytics_readonly` cannot write to `raw/`, `quarantine/`, or `curated/` or read `raw/`/`curated_restricted/`.
- Built `security_audit.py` (`src/storage/security_audit.py`) verifying 12-case IAM access matrix, insecure HTTP denial, unencrypted upload denial, JSON policy validity, and lake control flags.
- Created CloudFormation (`infra/cloudformation/metromart_datalake.yaml`) and Terraform (`infra/terraform/*.tf`) IaC templates (Extension H).

## Evidence & Tests
- Unit tests: `tests/test_member1_storage_security.py`
- Evidence folder: `docs/evidence/member1/` (`aws_readiness.json`, `security_audit.json`, `zone_summary.json`)
