terraform {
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
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    sfn              = lookup(var.service_endpoints, "states", var.endpoint)
    cloudwatchevents = lookup(var.service_endpoints, "events", var.endpoint)
    sqs              = lookup(var.service_endpoints, "sqs", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_sfn_state_machine" "work" {
  name     = "event-workflow"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  tags     = { Environment = var.environment }
  definition = jsonencode({
    StartAt = "Wait"
    States = {
      Wait   = { Type = "Wait", Seconds = 1, Next = "Result" }
      Result = { Type = "Pass", Parameters = { "order.$" = "$.order", environment = var.environment }, End = true }
    }
  })
}
resource "aws_sfn_alias" "live" {
  name = "live"
  routing_configuration {
    state_machine_version_arn = aws_sfn_state_machine.work.state_machine_version_arn
    weight                    = 100
  }
}
resource "aws_cloudwatch_event_rule" "orders" {
  name          = "workflow-orders"
  event_pattern = jsonencode({ source = ["application"], detail = { order = [{ exists = true }] } })
}
resource "aws_cloudwatch_event_target" "workflow" {
  rule      = aws_cloudwatch_event_rule.orders.name
  target_id = "workflow"
  arn       = aws_sfn_alias.live.arn
  role_arn  = "arn:aws:iam::000000000000:role/events"
  input_transformer {
    input_paths    = { order = "$.detail.order" }
    input_template = "{\"order\":<order>}"
  }
}
resource "aws_sqs_queue" "results" { name = "workflow-results" }
resource "aws_cloudwatch_event_rule" "done" {
  name = "workflow-status"
  event_pattern = jsonencode({
    source = ["aws.states"], detail-type = ["Step Functions Execution Status Change"]
    detail = { stateMachineArn = [aws_sfn_state_machine.work.arn], status = ["SUCCEEDED"] }
  })
}
resource "aws_cloudwatch_event_target" "result" {
  rule      = aws_cloudwatch_event_rule.done.name
  target_id = "result"
  arn       = aws_sqs_queue.results.arn
}
output "machine" { value = aws_sfn_state_machine.work.arn }
output "version" { value = aws_sfn_state_machine.work.state_machine_version_arn }
output "alias" { value = aws_sfn_alias.live.arn }
output "queue" { value = aws_sqs_queue.results.url }
