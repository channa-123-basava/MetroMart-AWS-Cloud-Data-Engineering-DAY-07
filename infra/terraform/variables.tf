variable "aws_region" {
  type    = string
  default = "ap-south-1"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "project_prefix" {
  type    = string
  default = "metromart-datalake"
}

variable "glue_database_name" {
  type    = string
  default = "metromart_curated_db"
}
