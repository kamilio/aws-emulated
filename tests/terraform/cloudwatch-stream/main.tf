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
variable "metric" { default = "Requests" }
variable "format" { default = "json" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3         = lookup(var.service_endpoints, "s3", var.endpoint)
    firehose   = lookup(var.service_endpoints, "firehose", var.endpoint)
    cloudwatch = lookup(var.service_endpoints, "cloudwatch", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "terraform" } }
}
resource "aws_s3_bucket" "metrics" {
  bucket        = "terraform-cloudwatch-metrics"
  force_destroy = true
}
resource "aws_kinesis_firehose_delivery_stream" "metrics" {
  name        = "metrics"
  destination = "extended_s3"
  extended_s3_configuration {
    role_arn           = "arn:aws:iam::000000000000:role/metric-delivery"
    bucket_arn         = aws_s3_bucket.metrics.arn
    buffering_size     = 1
    buffering_interval = 1
  }
}
resource "aws_cloudwatch_metric_stream" "app" {
  name                            = "local-application"
  role_arn                        = "arn:aws:iam::000000000000:role/metric-stream"
  firehose_arn                    = aws_kinesis_firehose_delivery_stream.metrics.arn
  output_format                   = var.format
  include_linked_accounts_metrics = true
  include_filter {
    namespace    = "Application"
    metric_names = [var.metric]
  }
  statistics_configuration {
    additional_statistics = ["p99"]
    include_metric {
      namespace   = "Application"
      metric_name = var.metric
    }
  }
  tags = { Metric = var.metric }
}
output "stream_arn" { value = aws_cloudwatch_metric_stream.app.arn }
