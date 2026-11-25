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
    sts    = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_lambda_function" "app" {
  function_name    = "rust-terraform-permission"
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

variable "source_bucket" { default = "development-events" }
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
resource "aws_lambda_permission" "account" {
  statement_id  = "AccountInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.app.function_name
  principal     = "arn:aws:iam::123456789012:root"
}
resource "aws_lambda_permission" "source" {
  statement_id   = "BucketInvoke"
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.app.function_name
  qualifier      = aws_lambda_function.app.version
  principal      = "s3.amazonaws.com"
  source_arn     = "arn:aws:s3:::${var.source_bucket}"
  source_account = "000000000000"
}
resource "aws_lambda_permission" "url" {
  statement_id           = "PublicUrl"
  action                 = "lambda:InvokeFunctionUrl"
  function_name          = aws_lambda_function.app.function_name
  qualifier              = aws_lambda_alias.live.name
  principal              = "*"
  function_url_auth_type = "NONE"
}
resource "aws_lambda_permission" "via_url" {
  statement_id             = "PublicInvokeViaUrl"
  action                   = "lambda:InvokeFunction"
  function_name            = aws_lambda_function.app.function_name
  qualifier                = aws_lambda_alias.live.name
  principal                = "*"
  invoked_via_function_url = true
}
resource "aws_lambda_permission" "organization" {
  statement_id     = "OrganizationInvoke"
  action           = "lambda:InvokeFunction"
  function_name    = aws_lambda_function.app.function_name
  principal        = "*"
  principal_org_id = "o-0123456789"
}
output "alias_arn" { value = aws_lambda_alias.live.arn }
