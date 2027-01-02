resource "random_pet" "bucket_suffix" {
  length    = 2
  separator = "-"
}

resource "aws_s3_bucket" "retail_data" {
  bucket        = "${var.s3_bucket_prefix}-${random_pet.bucket_suffix.id}"
  force_destroy = true
}

resource "aws_glue_catalog_database" "retail_db" {
  name = var.glue_database_name
}

resource "aws_iam_role" "glue_retail_role" {
  name = "AWSGlueServiceRole-Retail"
  path = "/service-role/"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = join(".", ["glue", "amazonaws", "com"]) }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "glue_retail_policy" {
  name = "GlueRetailS3AndCatalogPolicy"
  role = aws_iam_role.glue_retail_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation", "s3:ListBucket"]
        Resource = aws_s3_bucket.retail_data.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${aws_s3_bucket.retail_data.arn}/processed/retail/*"
      },
      {
        Effect   = "Allow"
        Action   = ["glue:*"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "*"
      }
    ]
  })
}

resource "aws_glue_crawler" "retail_crawler" {
  name          = var.glue_crawler_name
  database_name = aws_glue_catalog_database.retail_db.name
  role          = aws_iam_role.glue_retail_role.arn

  s3_target { path = "s3://${aws_s3_bucket.retail_data.bucket}/processed/retail/transactions/" }
  s3_target { path = "s3://${aws_s3_bucket.retail_data.bucket}/processed/retail/country_sales/" }
  s3_target { path = "s3://${aws_s3_bucket.retail_data.bucket}/processed/retail/monthly_sales/" }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DEPRECATE_IN_DATABASE"
  }
}

resource "aws_iam_user" "pipeline_user" {
  name = "retail-pipeline-user"
}

resource "aws_iam_access_key" "pipeline_key" {
  user = aws_iam_user.pipeline_user.name
}

resource "aws_iam_user_policy" "pipeline_policy" {
  name = "RetailPipelinePolicy"
  user = aws_iam_user.pipeline_user.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = aws_s3_bucket.retail_data.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${aws_s3_bucket.retail_data.arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = ["glue:*"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = aws_iam_role.glue_retail_role.arn
      }
    ]
  })
}

resource "kubernetes_secret" "spark_secret" {
  metadata {
    name      = "spark-secret"
    namespace = "spark-apps"
  }

  data = {
    AWS_ACCESS_KEY_ID     = aws_iam_access_key.pipeline_key.id
    AWS_SECRET_ACCESS_KEY = aws_iam_access_key.pipeline_key.secret
  }
}

resource "kubernetes_secret" "trino_aws" {
  metadata {
    name      = "trino-aws"
    namespace = "query-engine"
  }

  data = {
    AWS_ACCESS_KEY_ID     = aws_iam_access_key.pipeline_key.id
    AWS_SECRET_ACCESS_KEY = aws_iam_access_key.pipeline_key.secret
  }
}

resource "kubernetes_secret" "airflow_aws_conn" {
  metadata {
    name      = "airflow-aws-conn"
    namespace = "airflow"
  }

  data = {
    AIRFLOW_CONN_AWS_CONN = "aws://${urlencode(aws_iam_access_key.pipeline_key.id)}:${urlencode(aws_iam_access_key.pipeline_key.secret)}@?region_name=${var.aws_region}"
    AIRFLOW_VAR_S3_BUCKET = aws_s3_bucket.retail_data.bucket
  }
}
