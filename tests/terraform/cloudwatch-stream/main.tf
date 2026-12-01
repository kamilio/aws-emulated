terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "metric" { default = "Requests" }
variable "format" { default = "json" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatch = var.endpoint
    sts        = var.endpoint
  }
  default_tags { tags = { ManagedBy = "terraform" } }
}
resource "aws_cloudwatch_metric_stream" "app" {
  name                            = "local-application"
  role_arn                        = "arn:aws:iam::000000000000:role/metric-stream"
  firehose_arn                    = "arn:aws:firehose:us-east-1:000000000000:deliverystream/metrics"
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
