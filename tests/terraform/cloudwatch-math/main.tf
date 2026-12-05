terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "threshold" { default = 5 }
variable "expression" { default = "100 * errors / requests" }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatch = lookup(var.service_endpoints, "cloudwatch", var.endpoint)
    sns        = lookup(var.service_endpoints, "sns", var.endpoint)
    sqs        = lookup(var.service_endpoints, "sqs", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_sns_topic" "alarms" { name = "application-alarms" }
resource "aws_sqs_queue" "alarms" { name = "application-alarms" }
resource "aws_sqs_queue_policy" "alarms" {
  queue_url = aws_sqs_queue.alarms.url
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect    = "Allow"
    Principal = { Service = "sns.amazonaws.com" }
    Action    = "sqs:SendMessage"
    Resource  = aws_sqs_queue.alarms.arn
    Condition = { ArnEquals = { "aws:SourceArn" = aws_sns_topic.alarms.arn } }
  }] })
}
resource "aws_sns_topic_subscription" "alarms" {
  topic_arn = aws_sns_topic.alarms.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.alarms.arn
}
resource "aws_cloudwatch_metric_alarm" "requests" {
  alarm_name          = "application-error-rate"
  alarm_description   = "Application error percentage"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  datapoints_to_alarm = 1
  metric_query {
    id          = "rate"
    expression  = var.expression
    label       = "Error <rate> & requests"
    return_data = true
  }
  metric_query {
    id          = "errors"
    return_data = false
    metric {
      namespace   = "TerraformMath"
      metric_name = "Errors"
      period      = 60
      stat        = "Sum"
      unit        = "Count"
    }
  }
  metric_query {
    id          = "requests"
    return_data = false
    metric {
      namespace   = "TerraformMath"
      metric_name = "Requests"
      period      = 60
      stat        = "Sum"
      unit        = "Count"
    }
  }
  threshold          = var.threshold
  treat_missing_data = "missing"
  alarm_actions      = [aws_sns_topic.alarms.arn]
  ok_actions         = [aws_sns_topic.alarms.arn]
  tags               = { Environment = var.environment }
}
output "alarm_arn" { value = aws_cloudwatch_metric_alarm.requests.arn }
output "queue_url" { value = aws_sqs_queue.alarms.url }
