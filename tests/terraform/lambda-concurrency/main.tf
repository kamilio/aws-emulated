terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "capacity" { default = 1 }
variable "generation" { default = "first" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    lambda = var.endpoint
    sts    = var.endpoint
  }
}
resource "aws_lambda_function" "app" {
  function_name                  = "rust-terraform-concurrency"
  role                           = "arn:aws:iam::000000000000:role/lambda-role"
  runtime                        = "python3.12"
  handler                        = "app.handler"
  filename                       = "function.zip"
  source_code_hash               = filebase64sha256("function.zip")
  publish                        = true
  timeout                        = 5
  memory_size                    = 256
  reserved_concurrent_executions = 3
  environment { variables = { GENERATION = var.generation } }
}
resource "aws_lambda_alias" "live" {
  function_name    = aws_lambda_function.app.function_name
  name             = "live"
  function_version = aws_lambda_function.app.version
}
resource "aws_lambda_provisioned_concurrency_config" "warm" {
  function_name                     = aws_lambda_function.app.function_name
  qualifier                         = aws_lambda_alias.live.name
  provisioned_concurrent_executions = var.capacity
}
output "function_name" { value = aws_lambda_function.app.function_name }
output "version" { value = aws_lambda_function.app.version }
output "concurrency_id" { value = aws_lambda_provisioned_concurrency_config.warm.id }
