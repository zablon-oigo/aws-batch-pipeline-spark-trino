variable "aws_region" {
  description = "AWS region for S3 and Glue resources"
  type        = string
  default     = "us-east-1"
}

variable "s3_bucket_prefix" {
  description = "Prefix for the auto-generated random_pet S3 bucket name"
  type        = string
  default     = "retail-lakehouse"
}

variable "glue_database_name" {
  description = "AWS Glue Data Catalog database name"
  type        = string
  default     = "retail_db"
}

variable "glue_crawler_name" {
  description = "AWS Glue Crawler name"
  type        = string
  default     = "retail_crawler"
}
