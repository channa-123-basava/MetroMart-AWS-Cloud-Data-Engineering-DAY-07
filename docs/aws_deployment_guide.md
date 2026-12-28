# AWS Deployment Guide (Manual Approval Required)

> **Cost & Security Notice:** No AWS resources have been provisioned automatically by this repository. Local `aws sts get-caller-identity` returned `NoCredentials`. Deploy only after verifying account credentials, budget alerts, and team approval.

## Prerequisites
1. AWS CLI v2 configured with a non-root IAM role/SSO session (`aws sso login` or `aws configure`).
2. Verify identity (read-only): `python scripts/verify_aws_readiness.py`
3. Set `METROMART_PII_SALT` in AWS Secrets Manager / Glue job parameters (do not hard-code).

## Option A – CloudFormation Deployment
```bash
aws cloudformation validate-template \
  --template-body file://infra/cloudformation/metromart_datalake.yaml

aws cloudformation deploy \
  --template-file infra/cloudformation/metromart_datalake.yaml \
  --stack-name metromart-day07-dev \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides EnvironmentName=dev BucketPrefix=metromart-datalake GlueDatabaseName=metromart_curated_db
```

## Option B – Terraform Deployment
```bash
cd infra/terraform
terraform init
terraform plan -var="environment=dev" -var="aws_region=ap-south-1"
# Review plan carefully before applying:
# terraform apply
```

## Upload Glue Job & Run DDL
1. Upload `src/etl/glue_pyspark_job.py` to `s3://<bucket>/scripts/glue_pyspark_job.py`.
2. Create an AWS Glue 4.0 ETL job using `TransformationRoleArn` and job arguments `--raw-bucket`, `--curated-bucket`, `--quarantine-bucket`, `--run-id`.
3. Update bucket name placeholders in `sql/glue_catalog_ddl.sql` and execute in Amazon Athena WorkGroup `metromart-datalake-analytics-dev`.
4. Deploy `monitoring/cloudwatch_alarms.json` alarms via `aws cloudwatch put-metric-alarm`.
5. For streaming, deploy `src/ingestion/kinesis_lambda_handler.py` behind a Kinesis Data Stream event source mapping.

## Tear Down
Remember to empty S3 object versions and delete the CloudFormation stack / run `terraform destroy` after review to avoid ongoing charges.
