terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "environment" { default = "development" }
variable "prefix" { default = "incoming/" }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3             = local.endpoints.s3
    lambda         = local.endpoints.lambda
    cloudwatchlogs = local.endpoints.logs
    sts            = local.endpoints.sts
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_s3_bucket" "objects" {
  bucket        = "terraform-independent-function-events"
  force_destroy = true
  tags          = { Team = var.environment }
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "/aws/lambda/terraform-object-handler"
  retention_in_days = 7
}
resource "aws_lambda_function" "app" {
  function_name    = "terraform-object-handler"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.12"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  timeout          = 10
  memory_size      = 256
  environment {
    variables = { AWS_ENDPOINT_URL_S3 = local.endpoints.s3, APP_ENVIRONMENT = var.environment }
  }
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.app.name
  }
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
resource "aws_lambda_permission" "objects" {
  statement_id   = "AllowS3"
  action         = "lambda:InvokeFunction"
  function_name  = aws_lambda_function.app.function_name
  qualifier      = aws_lambda_alias.live.name
  principal      = "s3.amazonaws.com"
  source_arn     = aws_s3_bucket.objects.arn
  source_account = "000000000000"
}
resource "aws_s3_bucket_notification" "objects" {
  bucket = aws_s3_bucket.objects.id
  lambda_function {
    id                  = "native-object-handler"
    lambda_function_arn = aws_lambda_alias.live.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = var.prefix
    filter_suffix       = ".json"
  }
  depends_on = [aws_lambda_permission.objects]
}
