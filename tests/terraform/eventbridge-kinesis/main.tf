terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "partition_path" { default = "$.detail.tenant" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatchevents = var.endpoint
    kinesis          = var.endpoint
    iam              = var.endpoint
    sqs              = var.endpoint
    sts              = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_kinesis_stream" "events" {
  name             = "terraform-routed-events"
  shard_count      = 2
  retention_period = 24
  encryption_type  = "NONE"
  stream_mode_details { stream_mode = "PROVISIONED" }
  tags = { Environment = var.environment }
}
resource "aws_iam_role" "events" {
  name = "terraform-event-stream-writer"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "events.amazonaws.com" }
  }] })
}
resource "aws_iam_role_policy" "write" {
  role = aws_iam_role.events.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Action = "kinesis:PutRecord", Resource = aws_kinesis_stream.events.arn
  }] })
}
resource "aws_cloudwatch_event_bus" "app" { name = "stream-application" }
resource "aws_cloudwatch_event_rule" "orders" {
  name           = "orders"
  event_bus_name = aws_cloudwatch_event_bus.app.name
  event_pattern  = jsonencode({ source = ["application"] })
}
resource "aws_sqs_queue" "dead" { name = "terraform-stream-dead" }
resource "aws_cloudwatch_event_target" "stream" {
  target_id      = "stream"
  event_bus_name = aws_cloudwatch_event_bus.app.name
  rule           = aws_cloudwatch_event_rule.orders.name
  arn            = aws_kinesis_stream.events.arn
  role_arn       = aws_iam_role.events.arn
  kinesis_target { partition_key_path = var.partition_path }
  input_transformer {
    input_paths    = { order = "$.detail.order", tenant = "$.detail.tenant" }
    input_template = <<-JSON
      {"order":<order>,"tenant":<tenant>,"environment":"${var.environment}"}
    JSON
  }
  retry_policy {
    maximum_event_age_in_seconds = 120
    maximum_retry_attempts       = 3
  }
  dead_letter_config { arn = aws_sqs_queue.dead.arn }
}
output "stream" { value = aws_kinesis_stream.events.name }
output "bus" { value = aws_cloudwatch_event_bus.app.name }
output "dead" { value = aws_sqs_queue.dead.url }
