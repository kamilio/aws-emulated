terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "destination" { default = "kinesis" }
variable "pattern" { default = "ERROR" }
variable "distribution" { default = "ByLogStream" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    cloudwatchlogs = var.endpoint
    kinesis        = var.endpoint
    firehose       = var.endpoint
    s3             = var.endpoint
    iam            = var.endpoint
    sts            = var.endpoint
  }
}
resource "aws_cloudwatch_log_group" "app" { name = "application" }
resource "aws_cloudwatch_log_stream" "app" {
  name           = "app"
  log_group_name = aws_cloudwatch_log_group.app.name
}
resource "aws_kinesis_stream" "events" {
  count       = var.destination == "kinesis" ? 1 : 0
  name        = "destination"
  shard_count = 2
}
resource "aws_s3_bucket" "events" {
  count         = var.destination == "firehose" ? 1 : 0
  bucket        = "terraform-log-subscriptions"
  force_destroy = true
}
resource "aws_iam_role" "delivery" {
  name = "terraform-log-subscriptions"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = ["logs.amazonaws.com", "firehose.amazonaws.com"] } }]
  })
}
resource "aws_kinesis_firehose_delivery_stream" "events" {
  count       = var.destination == "firehose" ? 1 : 0
  name        = "log-destination"
  destination = "extended_s3"
  extended_s3_configuration {
    role_arn           = aws_iam_role.delivery.arn
    bucket_arn         = aws_s3_bucket.events[0].arn
    buffering_size     = 1
    buffering_interval = 1
  }
}
resource "aws_iam_role_policy" "delivery" {
  role = aws_iam_role.delivery.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = var.destination == "kinesis" ? ["kinesis:PutRecord"] : ["firehose:PutRecord", "s3:GetBucketLocation", "s3:ListBucket", "s3:PutObject"]
      Effect = "Allow"
      Resource = var.destination == "kinesis" ? [aws_kinesis_stream.events[0].arn] : [
        aws_kinesis_firehose_delivery_stream.events[0].arn,
        aws_s3_bucket.events[0].arn, "${aws_s3_bucket.events[0].arn}/*"
      ]
    }]
  })
}
resource "aws_cloudwatch_log_subscription_filter" "events" {
  name            = "forward-events"
  log_group_name  = aws_cloudwatch_log_group.app.name
  filter_pattern  = var.pattern
  destination_arn = var.destination == "kinesis" ? aws_kinesis_stream.events[0].arn : aws_kinesis_firehose_delivery_stream.events[0].arn
  role_arn        = aws_iam_role.delivery.arn
  distribution    = var.distribution
  depends_on      = [aws_iam_role_policy.delivery]
}
