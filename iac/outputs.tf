output "s3_bucket_name" {
  value = aws_s3_bucket.retail_data.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.retail_db.name
}

output "glue_crawler" {
  value = aws_glue_crawler.retail_crawler.name
}
