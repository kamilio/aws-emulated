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
variable "retention" { default = 3 }
variable "environment" { default = "development" }
variable "protected" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatchlogs = lookup(var.service_endpoints, "logs", var.endpoint)
    cloudwatch     = lookup(var.service_endpoints, "cloudwatch", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cloudwatch_log_group" "app" {
  name                        = "/aws-emulated/application"
  retention_in_days           = var.retention
  log_group_class             = "STANDARD"
  deletion_protection_enabled = var.protected
  tags                        = { Environment = var.environment }
}
resource "aws_cloudwatch_log_stream" "app" {
  name           = "application"
  log_group_name = aws_cloudwatch_log_group.app.name
}
output "group_name" { value = aws_cloudwatch_log_group.app.name }
output "group_arn" { value = aws_cloudwatch_log_group.app.arn }
output "stream_name" { value = aws_cloudwatch_log_stream.app.name }

variable "metric_value" { default = "1" }
variable "filter_pattern" { default = "ERROR" }
resource "aws_cloudwatch_log_metric_filter" "errors" {
  name           = "application-errors"
  log_group_name = aws_cloudwatch_log_group.app.name
  pattern        = var.filter_pattern
  metric_transformation {
    name          = "Errors"
    namespace     = "Application"
    value         = var.metric_value
    default_value = "7"
    unit          = "Count"
  }
}
resource "aws_cloudwatch_log_metric_filter" "bytes" {
  name           = "application-bytes"
  log_group_name = aws_cloudwatch_log_group.app.name
  pattern        = "{ $.bytes = * && $.region = * }"
  metric_transformation {
    name       = "Bytes"
    namespace  = "Application"
    value      = "$.bytes"
    unit       = "Bytes"
    dimensions = { Region = "$.region" }
  }
}
resource "aws_cloudwatch_metric_alarm" "errors" {
  alarm_name          = "application-log-errors"
  namespace           = "Application"
  metric_name         = "Errors"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
}
