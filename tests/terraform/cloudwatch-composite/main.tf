terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "revision" { default = "first" }
variable "suppression" { default = true }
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
  }
}
resource "aws_sqs_queue" "events" { name = "composite-events" }
resource "aws_sns_topic" "events" { name = "composite-events" }
resource "aws_sns_topic_subscription" "events" {
  topic_arn = aws_sns_topic.events.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.events.arn
}
resource "aws_cloudwatch_metric_alarm" "child" {
  alarm_name          = "composite-child"
  namespace           = "CompositeTerraform"
  metric_name         = "Errors"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "ignore"
}
resource "aws_cloudwatch_metric_alarm" "maintenance" {
  alarm_name          = "composite-maintenance"
  namespace           = "CompositeTerraform"
  metric_name         = "Maintenance"
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "ignore"
}
resource "aws_cloudwatch_composite_alarm" "parent" {
  alarm_name        = "composite-parent"
  alarm_description = "Local application health"
  alarm_rule        = var.revision == "first" ? "ALARM(\"${aws_cloudwatch_metric_alarm.child.arn}\")" : "NOT OK(\"${aws_cloudwatch_metric_alarm.child.arn}\")"
  alarm_actions     = [aws_sns_topic.events.arn]
  ok_actions        = [aws_sns_topic.events.arn]
  tags              = { Revision = var.revision }
  dynamic "actions_suppressor" {
    for_each = var.suppression ? [1] : []
    content {
      alarm            = aws_cloudwatch_metric_alarm.maintenance.arn
      wait_period      = var.revision == "first" ? 2 : 1
      extension_period = var.revision == "first" ? 3 : 2
    }
  }
  depends_on = [aws_sns_topic_subscription.events]
}
resource "aws_cloudwatch_composite_alarm" "root" {
  alarm_name = "composite-root"
  alarm_rule = "ALARM(\"${aws_cloudwatch_composite_alarm.parent.alarm_name}\")"
}
output "parent" { value = aws_cloudwatch_composite_alarm.parent.alarm_name }
output "queue" { value = aws_sqs_queue.events.url }
