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
  function_name    = "rust-terraform-async"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  description      = var.value
  timeout          = 10
  memory_size      = 256
  environment { variables = { GREETING = var.value } }
  tags = { Team = var.value }
}
output "function_name" { value = aws_lambda_function.app.function_name }
output "version" { value = aws_lambda_function.app.version }

variable "max_age" { default = 60 }
variable "retries" { default = 1 }
resource "aws_sqs_queue" "result" {
  name = "rust-terraform-lambda-result"
}
resource "aws_lambda_function_event_invoke_config" "app" {
  function_name                = aws_lambda_function.app.function_name
  qualifier                    = aws_lambda_function.app.version
  maximum_event_age_in_seconds = var.max_age
  maximum_retry_attempts       = var.retries
  destination_config {
    on_success { destination = aws_sqs_queue.result.arn }
    on_failure { destination = aws_sqs_queue.result.arn }
  }
}
