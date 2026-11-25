terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "value" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    lambda = var.endpoint
    sqs    = var.endpoint
    sts    = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_lambda_function" "app" {
  function_name    = "rust-terraform-alias-worker"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  description      = var.value
  timeout          = 10
  memory_size      = 256
  environment { variables = { GREETING = var.value, AUDIT = aws_sqs_queue.audit.url } }
  tags = { Team = var.value }
}
output "function_name" { value = aws_lambda_function.app.function_name }
output "version" { value = aws_lambda_function.app.version }

variable "enabled" { default = true }
variable "batch_size" { default = 1 }
resource "aws_sqs_queue" "source" {
  name                       = "rust-terraform-alias-source"
  visibility_timeout_seconds = 30
}
resource "aws_sqs_queue" "audit" {
  name = "rust-terraform-alias-audit"
}
resource "aws_lambda_event_source_mapping" "queue" {
  event_source_arn        = aws_sqs_queue.source.arn
  function_name           = aws_lambda_alias.live.arn
  batch_size              = var.batch_size
  enabled                 = var.enabled
  function_response_types = ["ReportBatchItemFailures"]
  tags                    = { Team = var.value }
}
output "mapping_id" { value = aws_lambda_event_source_mapping.queue.uuid }
output "source_url" { value = aws_sqs_queue.source.url }
output "audit_url" { value = aws_sqs_queue.audit.url }

variable "canary_version" { default = "" }
variable "canary_weight" { default = 1.0 }
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
  description      = var.value
  dynamic "routing_config" {
    for_each = var.canary_version == "" ? [] : [var.canary_version]
    content {
      additional_version_weights = { (routing_config.value) = var.canary_weight }
    }
  }
}
resource "aws_lambda_function_event_invoke_config" "live" {
  function_name          = aws_lambda_function.app.function_name
  qualifier              = aws_lambda_alias.live.name
  maximum_retry_attempts = 0
  destination_config {
    on_success { destination = aws_sqs_queue.audit.arn }
    on_failure { destination = aws_sqs_queue.audit.arn }
  }
}
output "alias_arn" { value = aws_lambda_alias.live.arn }
