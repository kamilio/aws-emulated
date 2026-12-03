terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "environment" { default = "development" }
variable "compression" { default = "GZIP" }
variable "kinesis_source" { default = false }
variable "shard_count" { default = 1 }
variable "encrypt" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    sns              = lookup(var.service_endpoints, "sns", var.endpoint)
    cloudwatchevents = lookup(var.service_endpoints, "events", var.endpoint)
    s3               = lookup(var.service_endpoints, "s3", var.endpoint)
    kms              = lookup(var.service_endpoints, "kms", var.endpoint)
    firehose         = lookup(var.service_endpoints, "firehose", var.endpoint)
    kinesis          = lookup(var.service_endpoints, "kinesis", var.endpoint)
    iam              = lookup(var.service_endpoints, "iam", var.endpoint)
    sts              = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_kms_key" "delivery" {
  count                   = var.encrypt ? 1 : 0
  description             = "Firehose S3 encryption"
  deletion_window_in_days = 7
}
resource "aws_s3_bucket" "events" {
  bucket        = "terraform-firehose-events"
  force_destroy = true
}
resource "aws_iam_role" "delivery" {
  name = "terraform-firehose"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "firehose.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy" "delivery" {
  role = aws_iam_role.delivery.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{ Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:PutObject"], Effect = "Allow", Resource = [aws_s3_bucket.events.arn, "${aws_s3_bucket.events.arn}/*"] }],
      var.encrypt ? [{ Action = ["kms:GenerateDataKey", "kms:Decrypt"], Effect = "Allow", Resource = [aws_kms_key.delivery[0].arn] }] : []
    )
  })
}
resource "aws_kinesis_stream" "source" {
  count       = var.kinesis_source ? 1 : 0
  name        = "terraform-firehose-source"
  shard_count = var.shard_count
}
resource "aws_iam_role_policy" "source" {
  count = var.kinesis_source ? 1 : 0
  role  = aws_iam_role.delivery.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action   = ["kinesis:DescribeStream", "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:ListShards"]
      Effect   = "Allow"
      Resource = aws_kinesis_stream.source[0].arn
    }]
  })
}
resource "aws_kinesis_firehose_delivery_stream" "events" {
  name        = "terraform-events"
  destination = "extended_s3"
  dynamic "kinesis_source_configuration" {
    for_each = aws_kinesis_stream.source
    content {
      kinesis_stream_arn = kinesis_source_configuration.value.arn
      role_arn           = aws_iam_role.delivery.arn
    }
  }
  extended_s3_configuration {
    role_arn            = aws_iam_role.delivery.arn
    bucket_arn          = aws_s3_bucket.events.arn
    kms_key_arn         = var.encrypt ? aws_kms_key.delivery[0].arn : null
    buffering_size      = 1
    buffering_interval  = 1
    compression_format  = var.compression
    prefix              = "${var.environment}/!{timestamp:yyyy/MM/dd/HH}/"
    error_output_prefix = "errors/!{firehose:error-output-type}/"
  }
  tags = { Environment = var.environment }
}
output "stream" { value = aws_kinesis_firehose_delivery_stream.events.name }
output "arn" { value = aws_kinesis_firehose_delivery_stream.events.arn }
output "bucket" { value = aws_s3_bucket.events.bucket }
output "source" { value = var.kinesis_source ? aws_kinesis_stream.source[0].name : null }
