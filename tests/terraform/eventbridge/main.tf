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
variable "encrypt_queues" {
  type    = bool
  default = false
}
variable "environment" { default = "development" }
variable "event_source" { default = "application" }
variable "state" { default = "ENABLED" }
variable "schedule" { default = "rate(5 minutes)" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatchevents = lookup(var.service_endpoints, "events", var.endpoint)
    sqs              = lookup(var.service_endpoints, "sqs", var.endpoint)
    kms              = lookup(var.service_endpoints, "kms", var.endpoint)
    sns              = lookup(var.service_endpoints, "sns", var.endpoint)
    sts              = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cloudwatch_event_bus" "app" {
  name        = "application"
  description = "Local application events"
  tags        = { Environment = var.environment }
}
resource "aws_cloudwatch_event_bus_policy" "app" {
  event_bus_name = aws_cloudwatch_event_bus.app.name
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Sid    = "AllowLocalEvents", Effect = "Allow", Principal = { AWS = "arn:aws:iam::000000000000:root" },
    Action = "events:PutEvents", Resource = aws_cloudwatch_event_bus.app.arn
  }] })
}
resource "aws_cloudwatch_event_rule" "orders" {
  name           = "orders"
  event_bus_name = aws_cloudwatch_event_bus.app.name
  description    = "Application order events"
  event_pattern  = jsonencode({ source = [var.event_source], detail = { amount = [{ numeric = [">", 0] }] } })
  state          = var.state
  tags           = { Environment = var.environment }
}
resource "aws_sqs_queue" "orders" {
  name              = "event-orders"
  kms_master_key_id = var.encrypt_queues ? aws_kms_key.queues[0].arn : null
}
resource "aws_sqs_queue" "dead" {
  name              = "event-dead-letters"
  kms_master_key_id = var.encrypt_queues ? aws_kms_key.queues[0].arn : null
}
resource "aws_sqs_queue_policy" "orders" {
  queue_url = aws_sqs_queue.orders.url
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect    = "Allow", Principal = { Service = "events.amazonaws.com" }, Action = "sqs:SendMessage", Resource = aws_sqs_queue.orders.arn,
    Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.orders.arn } }
  }] })
}
resource "aws_cloudwatch_event_target" "queue" {
  target_id      = "orders-queue"
  rule           = aws_cloudwatch_event_rule.orders.name
  event_bus_name = aws_cloudwatch_event_bus.app.name
  arn            = aws_sqs_queue.orders.arn
  input_transformer {
    input_paths    = { amount = "$.detail.amount", id = "$.detail.order" }
    input_template = "{\"order\":<id>,\"amount\":<amount>,\"environment\":\"${var.environment}\"}"
  }
  retry_policy {
    maximum_retry_attempts       = 2
    maximum_event_age_in_seconds = 60
  }
  dead_letter_config { arn = aws_sqs_queue.dead.arn }
}
resource "aws_sns_topic" "orders" { name = "event-orders" }
resource "aws_sns_topic_policy" "orders" {
  arn = aws_sns_topic.orders.arn
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Principal = { Service = "events.amazonaws.com" },
    Action = "sns:Publish", Resource = aws_sns_topic.orders.arn
  }] })
}
resource "aws_cloudwatch_event_target" "topic" {
  depends_on     = [aws_sns_topic_policy.orders]
  target_id      = "orders-topic"
  rule           = aws_cloudwatch_event_rule.orders.name
  event_bus_name = aws_cloudwatch_event_bus.app.name
  arn            = aws_sns_topic.orders.arn
  input_path     = "$.detail"
}
output "bus_arn" { value = aws_cloudwatch_event_bus.app.arn }
output "rule_arn" { value = aws_cloudwatch_event_rule.orders.arn }
output "queue_url" { value = aws_sqs_queue.orders.url }

resource "aws_cloudwatch_event_rule" "scheduled" {
  name                = "scheduled"
  schedule_expression = var.schedule
  state               = var.state
  tags                = { Environment = var.environment }
}
resource "aws_cloudwatch_event_target" "scheduled" {
  target_id = "scheduled-queue"
  rule      = aws_cloudwatch_event_rule.scheduled.name
  arn       = aws_sqs_queue.orders.arn
  input     = jsonencode({ scheduled = true, environment = var.environment })
}

resource "aws_cloudwatch_event_bus" "forwarded" { name = "forwarded" }
resource "aws_cloudwatch_event_rule" "forwarded" {
  name           = "forwarded"
  event_bus_name = aws_cloudwatch_event_bus.forwarded.name
  event_pattern  = jsonencode({ source = [var.event_source] })
}
resource "aws_sqs_queue" "forwarded" {
  name              = "event-forwarded"
  kms_master_key_id = var.encrypt_queues ? aws_kms_key.queues[0].arn : null
}
resource "aws_cloudwatch_event_target" "forward" {
  target_id      = "forward"
  rule           = aws_cloudwatch_event_rule.orders.name
  event_bus_name = aws_cloudwatch_event_bus.app.name
  arn            = aws_cloudwatch_event_bus.forwarded.arn
}
resource "aws_cloudwatch_event_target" "forwarded" {
  target_id      = "forwarded-queue"
  rule           = aws_cloudwatch_event_rule.forwarded.name
  event_bus_name = aws_cloudwatch_event_bus.forwarded.name
  arn            = aws_sqs_queue.forwarded.arn
  input_path     = "$.detail"
}
output "forwarded_queue_url" { value = aws_sqs_queue.forwarded.url }

resource "aws_kms_key" "queues" {
  count       = var.encrypt_queues ? 1 : 0
  description = "EventBridge queues for ${var.environment}"
}
output "queue_key_arn" { value = var.encrypt_queues ? aws_kms_key.queues[0].arn : null }
output "dead_queue_url" { value = aws_sqs_queue.dead.url }
