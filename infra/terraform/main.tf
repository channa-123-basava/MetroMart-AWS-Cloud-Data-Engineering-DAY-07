# MetroMart Day 07 AWS Data Lake - Terraform Infrastructure (IaC)
# NOTE: Configuration only. Do NOT run `terraform apply` without explicit approval.

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

data "aws_caller_identity" "current" {}

resource "aws_kms_key" "datalake" {
  description             = "KMS key for MetroMart S3 Data Lake encryption at rest"
  enable_key_rotation     = true
  deletion_window_in_days = 14
}

resource "aws_kms_alias" "datalake" {
  name          = "alias/${var.project_prefix}-${var.environment}-kms"
  target_key_id = aws_kms_key.datalake.key_id
}

resource "aws_s3_bucket" "datalake" {
  bucket = "${var.project_prefix}-${var.environment}-${var.aws_region}-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket_versioning" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "datalake" {
  bucket                  = aws_s3_bucket.datalake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.datalake.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    id     = "raw-zone-lifecycle"
    status = "Enabled"
    filter { prefix = "raw/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER"
    }
    expiration { days = 365 }
    noncurrent_version_expiration { noncurrent_days = 60 }
  }

  rule {
    id     = "quarantine-retention"
    status = "Enabled"
    filter { prefix = "quarantine/" }
    expiration { days = 90 }
  }

  rule {
    id     = "curated-tiering"
    status = "Enabled"
    filter { prefix = "curated/" }
    transition {
      days          = 90
      storage_class = "STANDARD_IA"
    }
  }
}

resource "aws_glue_catalog_database" "curated" {
  name        = var.glue_database_name
  description = "MetroMart curated analytics database"
}

resource "aws_iam_role" "analytics_readonly" {
  name               = "${var.project_prefix}-analytics-readonly-${var.environment}"
  assume_role_policy = file("${path.module}/../iam/trust_policy_lambda.json")
}

resource "aws_cloudwatch_log_group" "pipeline" {
  name              = "/metromart/${var.environment}/pipeline"
  retention_in_days = 30
}
