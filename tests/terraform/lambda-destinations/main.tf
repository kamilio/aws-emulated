terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "generation" { default = "first" }
variable "temporary_storage" { default = 1024 }
variable "failure_to_bus" { default = false }
variable "recursive_loop" { default = "Terminate" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    lambda           = var.endpoint
    sqs              = var.endpoint
    sns              = var.endpoint
    cloudwatchevents = var.endpoint
    sts              = var.endpoint
  }
}
resource "aws_sqs_queue" "results" { name = "rust-terraform-destination-results" }
resource "aws_sqs_queue" "dead" { name = "rust-terraform-destination-dead" }
resource "aws_sns_topic" "results" { name = "rust-terraform-destination-results" }
resource "aws_sns_topic_subscription" "queue" {
  topic_arn            = aws_sns_topic.results.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.results.arn
  raw_message_delivery = true
}
resource "aws_cloudwatch_event_bus" "failures" { name = "rust-terraform-lambda-failures" }
resource "aws_cloudwatch_event_rule" "failure" {
  name           = "lambda-failures"
  event_bus_name = aws_cloudwatch_event_bus.failures.name
  event_pattern  = jsonencode({ source = ["lambda"], "detail-type" = ["Lambda Function Invocation Result - Failure"] })
}
resource "aws_cloudwatch_event_target" "queue" {
  rule           = aws_cloudwatch_event_rule.failure.name
  event_bus_name = aws_cloudwatch_event_bus.failures.name
  target_id      = "queue"
  arn            = aws_sqs_queue.results.arn
}
resource "aws_lambda_function" "receiver" {
  function_name    = "rust-terraform-destination-receiver"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.12"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  environment { variables = { GENERATION = "receiver" } }
}
resource "aws_lambda_function_event_invoke_config" "receiver" {
  function_name          = aws_lambda_function.receiver.function_name
  maximum_retry_attempts = 0
  destination_config {
    on_success { destination = aws_sqs_queue.results.arn }
  }
}
resource "aws_lambda_function" "source" {
  function_name    = "rust-terraform-destination-source"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.12"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  ephemeral_storage { size = var.temporary_storage }
  dead_letter_config { target_arn = aws_sqs_queue.dead.arn }
  environment { variables = { GENERATION = var.generation } }
}
resource "aws_lambda_alias" "source" {
  function_name    = aws_lambda_function.source.function_name
  name             = "live"
  function_version = aws_lambda_function.source.version
}
resource "aws_lambda_function_recursion_config" "source" {
  function_name  = aws_lambda_function.source.function_name
  recursive_loop = var.recursive_loop
}
resource "aws_lambda_function_event_invoke_config" "source" {
  function_name          = aws_lambda_function.source.function_name
  qualifier              = aws_lambda_alias.source.name
  maximum_retry_attempts = 0
  destination_config {
    on_success { destination = aws_lambda_function.receiver.arn }
    on_failure { destination = var.failure_to_bus ? aws_cloudwatch_event_bus.failures.arn : aws_sns_topic.results.arn }
  }
}
output "function_name" { value = aws_lambda_function.source.function_name }
output "version" { value = aws_lambda_function.source.version }
output "results" { value = aws_sqs_queue.results.url }
output "dead" { value = aws_sqs_queue.dead.url }
output "configuration_id" { value = aws_lambda_function_event_invoke_config.source.id }
