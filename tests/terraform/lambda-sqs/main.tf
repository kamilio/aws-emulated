terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "value" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    lambda = lookup(var.service_endpoints, "lambda", var.endpoint)
    sqs    = lookup(var.service_endpoints, "sqs", var.endpoint)
    sts    = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_lambda_function" "app" {
  function_name    = "rust-terraform-sqs-worker"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  description      = var.value
  timeout          = 10
  memory_size      = 256
  environment { variables = { GREETING = var.value, AUDIT = aws_sqs_queue.audit.url, AWS_ENDPOINT_URL_SQS = lookup(var.service_endpoints, "sqs", var.endpoint) } }
  tags = { Team = var.value }
}
output "function_name" { value = aws_lambda_function.app.function_name }
output "version" { value = aws_lambda_function.app.version }

variable "enabled" { default = true }
variable "batch_size" { default = 2 }
variable "filter_body" { default = "terraform invokes" }
variable "filter_enabled" { default = true }
resource "aws_sqs_queue" "source" {
  name                       = "rust-terraform-lambda-source"
  visibility_timeout_seconds = 30
}
resource "aws_sqs_queue" "audit" {
  name = "rust-terraform-lambda-audit"
}
resource "aws_lambda_event_source_mapping" "queue" {
  event_source_arn        = aws_sqs_queue.source.arn
  function_name           = aws_lambda_function.app.qualified_arn
  batch_size              = var.batch_size
  enabled                 = var.enabled
  function_response_types = ["ReportBatchItemFailures"]
  dynamic "filter_criteria" {
    for_each = var.filter_enabled ? [1] : []
    content {
      filter { pattern = jsonencode({ body = [var.filter_body] }) }
    }
  }
  tags = { Team = var.value }
}
output "mapping_id" { value = aws_lambda_event_source_mapping.queue.uuid }
output "source_url" { value = aws_sqs_queue.source.url }
output "audit_url" { value = aws_sqs_queue.audit.url }
