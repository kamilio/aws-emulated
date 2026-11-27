terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "compression" { default = "GZIP" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3       = var.endpoint
    firehose = var.endpoint
    iam      = var.endpoint
    sts      = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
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
    Version   = "2012-10-17"
    Statement = [{ Action = ["s3:GetBucketLocation", "s3:ListBucket", "s3:PutObject"], Effect = "Allow", Resource = [aws_s3_bucket.events.arn, "${aws_s3_bucket.events.arn}/*"] }]
  })
}
resource "aws_kinesis_firehose_delivery_stream" "events" {
  name        = "terraform-events"
  destination = "extended_s3"
  extended_s3_configuration {
    role_arn            = aws_iam_role.delivery.arn
    bucket_arn          = aws_s3_bucket.events.arn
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
