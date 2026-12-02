terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "environment" { default = "development" }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    sns            = local.endpoints.sns
    sqs            = local.endpoints.sqs
    lambda         = local.endpoints.lambda
    cloudwatchlogs = local.endpoints.logs
    sts            = local.endpoints.sts
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_sns_topic" "events" {
  name = "terraform-independent-events"
  tags = { Team = var.environment }
}
resource "aws_sqs_queue" "failed" { name = "terraform-independent-failures" }
resource "aws_sqs_queue_policy" "failed" {
  queue_url = aws_sqs_queue.failed.url
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect    = "Allow", Principal = { Service = "sns.amazonaws.com" },
    Action    = "sqs:SendMessage", Resource = aws_sqs_queue.failed.arn,
    Condition = { ArnEquals = { "aws:SourceArn" = aws_sns_topic.events.arn } }
  }] })
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "/aws/lambda/terraform-sns-handler"
  retention_in_days = 7
}
resource "aws_lambda_function" "app" {
  function_name    = "terraform-sns-handler"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.12"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  timeout          = 10
  memory_size      = 256
  environment { variables = { APP_ENVIRONMENT = var.environment } }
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
resource "aws_lambda_permission" "events" {
  statement_id  = "AllowSNS"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.app.function_name
  qualifier     = aws_lambda_alias.live.name
  principal     = "sns.amazonaws.com"
  source_arn    = aws_sns_topic.events.arn
}
resource "aws_sns_topic_subscription" "app" {
  topic_arn           = aws_sns_topic.events.arn
  protocol            = "lambda"
  endpoint            = aws_lambda_alias.live.arn
  filter_policy_scope = "MessageBody"
  filter_policy       = jsonencode({ environment = [var.environment] })
  redrive_policy      = jsonencode({ deadLetterTargetArn = aws_sqs_queue.failed.arn })
  depends_on          = [aws_lambda_permission.events, aws_sqs_queue_policy.failed]
}
