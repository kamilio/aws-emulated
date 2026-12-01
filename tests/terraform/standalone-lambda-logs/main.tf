terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "environment" { default = "development" }
variable "application_level" { default = "WARN" }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    lambda         = local.endpoints.lambda
    cloudwatchlogs = local.endpoints.logs
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "/local/standalone-function"
  retention_in_days = 7
  tags              = { Team = var.environment }
}
resource "aws_lambda_function" "app" {
  function_name    = "standalone-function"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.12"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  description      = var.environment
  timeout          = 10
  memory_size      = 256
  environment { variables = { GREETING = var.environment } }
  logging_config {
    log_format            = "JSON"
    log_group             = aws_cloudwatch_log_group.app.name
    application_log_level = var.application_level
    system_log_level      = "INFO"
  }
  tags = { Team = var.environment }
}
