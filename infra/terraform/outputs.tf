output "bucket_name" {
  value = aws_s3_bucket.datalake.bucket
}

output "kms_key_arn" {
  value = aws_kms_key.datalake.arn
}

output "glue_database_name" {
  value = aws_glue_catalog_database.curated.name
}

output "analytics_role_arn" {
  value = aws_iam_role.analytics_readonly.arn
}
