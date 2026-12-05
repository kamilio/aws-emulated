terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { cloudwatchlogs = var.endpoint }
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "/local/query-definition"
  retention_in_days = 7
}
resource "aws_cloudwatch_query_definition" "app" {
  name            = "Application/${var.revision}"
  log_group_names = [aws_cloudwatch_log_group.app.name]
  query_string    = "fields @timestamp, @message | filter revision = '${var.revision}' | sort @timestamp desc | limit 20"
}
output "query_id" { value = aws_cloudwatch_query_definition.app.query_definition_id }
resource "aws_cloudwatch_query_definition" "summary" {
  name            = "ApplicationSummary/${var.revision}"
  log_group_names = [aws_cloudwatch_log_group.app.name]
  query_string    = "filter revision = '${var.revision}' | filter ispresent(message) | filter message not like /heartbeat|healthcheck/ | stats count(*) as total, latest(message) as last by revision | sort total desc | limit 20"
}
output "summary_id" { value = aws_cloudwatch_query_definition.summary.query_definition_id }
