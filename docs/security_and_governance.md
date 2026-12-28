# Security, IAM & Data Governance

## Separate Least-Privilege IAM Roles

| Role | Policy File | Allowed Actions | Explicitly Denied |
|---|---|---|---|
| `metromart-ingestion-role` | `infra/iam/ingestion_role_policy.json` | Put/Get `raw/`, `quarantine/`, `metadata/`, `checkpoints/`; KMS Encrypt/GenerateDataKey; CloudWatch Logs | Put/Delete `curated/`; Delete `raw/` |
| `metromart-transformation-role` | `infra/iam/transformation_role_policy.json` | Read `raw/`; Read/Write `curated/`, `quarantine/`, `metadata/`; Glue Catalog DDL on `metromart_curated_db`; KMS; CloudWatch | Put/Delete `raw/` |
| `metromart-analytics-readonly-role` | `infra/iam/analytics_readonly_role_policy.json` | Read `curated/` only; Write `analytics/athena-results/`; Read-only Glue Catalog; Athena query execution; KMS Decrypt only | Put/Delete `raw/`, `quarantine/`, `curated/`; Read `raw/` and `curated_restricted/` |

Bucket policy (`infra/iam/bucket_policy.json`) additionally enforces:
- Explicit DENY for non-HTTPS (`aws:SecureTransport = false`).
- Explicit DENY for unencrypted `s3:PutObject` (`s3:x-amz-server-side-encryption != aws:kms`).
- Explicit DENY for deleting `raw/*` by any principal except break-glass admin.
- Explicit DENY for `analytics_readonly` writing/deleting `raw/`, `quarantine/`, or `curated/`.

## KMS Encryption & Key Rotation
- Customer Managed Key (CMK) defined in `infra/kms/kms_key_policy.json`, CloudFormation, and Terraform with `EnableKeyRotation: true` (automatic annual rotation).
- Key administration (`kms:Put*`, `kms:ScheduleKeyDeletion`, etc.) is separated from key usage (`kms:Encrypt`, `kms:Decrypt`, `kms:GenerateDataKey*`).
- Analytics role only receives `kms:Decrypt` and `kms:DescribeKey`.
- No root credentials or hard-coded access keys are used anywhere in the repository.

## Sensitive Customer Email Protection (PII)
- All emails in `customer_master.csv` are synthetic `@example.com` addresses.
- Plaintext `email` is **excluded** from the general curated `customer_master` Parquet table.
- Only `email_masked` (e.g., `s***@example.com`) and salted SHA-256 `email_hash` (salt injected via `METROMART_PII_SALT` env var) are written to `curated/customer_master/`.
- DuckDB / Athena analytics queries explicitly select non-PII columns and verify no plaintext `email` column appears in query results.

## Glue Catalog & Athena Access Control
- Analysts only hold `glue:Get*` permissions scoped to `database/metromart_curated_db` and `table/metromart_curated_db/*`.
- Athena WorkGroup (`metromart-datalake-analytics-<env>`) enforces encrypted result output under `analytics/athena-results/` (14-day lifecycle expiration).
- In production AWS deployments, pair IAM policies with **AWS Lake Formation** column-level tags for strict PII masking/row filters.

## Key Security Risks & Mitigations
1. **Public bucket exposure:** Mitigated by S3 Block Public Access (all 4 flags enabled) in IaC and local simulator metadata.
2. **Excessive IAM permissions:** Mitigated by three separate roles, scoped resource ARNs, and explicit `Deny` guardrails verified by automated policy tests (`src/storage/security_audit.py`).
3. **Accidental sensitive-data publication:** Mitigated by ETL column stripping + hashing, explicit `curated_restricted/` deny rule, and automated PII checks in analytics & quality gates.
