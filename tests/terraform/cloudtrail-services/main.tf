terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    cloudtrail       = var.endpoints["cloudtrail"]
    cloudwatchlogs   = var.endpoints["logs"]
    s3               = var.endpoints["s3"]
    iam              = var.endpoints["iam"]
    kinesis          = var.endpoints["kinesis"]
    firehose         = var.endpoints["firehose"]
    servicediscovery = var.endpoints["servicediscovery"]
  }
}
resource "aws_s3_bucket" "audit" {
  bucket        = "terraform-service-audit"
  force_destroy = true
}
resource "aws_s3_bucket" "records" {
  bucket        = "terraform-service-records"
  force_destroy = true
}
resource "aws_cloudwatch_log_group" "audit" {
  name = "/aws/cloudtrail/services"
}
resource "aws_iam_role" "delivery" {
  name = "terraform-service-delivery"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = ["cloudtrail.amazonaws.com", "firehose.amazonaws.com"] } }]
  })
}
resource "aws_iam_role_policy" "delivery" {
  name = "delivery"
  role = aws_iam_role.delivery.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.audit.arn}:*" },
      { Effect = "Allow", Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:PutObject"], Resource = [aws_s3_bucket.records.arn, "${aws_s3_bucket.records.arn}/*"] }
    ]
  })
}
resource "aws_cloudtrail" "audit" {
  name                       = "terraform-service-audit"
  s3_bucket_name             = aws_s3_bucket.audit.id
  cloud_watch_logs_group_arn = "${aws_cloudwatch_log_group.audit.arn}:*"
  cloud_watch_logs_role_arn  = aws_iam_role.delivery.arn
  event_selector {
    read_write_type           = "WriteOnly"
    include_management_events = true
  }
}
resource "aws_kinesis_stream" "app" {
  name        = "terraform-audited-stream"
  shard_count = 1
  tags        = { Revision = var.revision }
  depends_on  = [aws_cloudtrail.audit]
}
resource "aws_kinesis_firehose_delivery_stream" "app" {
  name        = "terraform-audited-firehose"
  destination = "extended_s3"
  extended_s3_configuration {
    role_arn           = aws_iam_role.delivery.arn
    bucket_arn         = aws_s3_bucket.records.arn
    buffering_interval = 1
    buffering_size     = 1
    prefix             = "${var.revision}/"
  }
  tags       = { Revision = var.revision }
  depends_on = [aws_cloudtrail.audit, aws_iam_role_policy.delivery]
}
resource "aws_service_discovery_http_namespace" "app" {
  name        = "terraform-audited-namespace"
  description = var.revision
  tags        = { Revision = var.revision }
  depends_on  = [aws_cloudtrail.audit]
}
