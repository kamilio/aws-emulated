terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    sns    = var.endpoint
    sqs    = var.endpoint
    lambda = var.endpoint
    sts    = var.endpoint
  }
}
resource "aws_sns_topic" "events" { name = "terraform-lambda-events" }
resource "aws_sqs_queue" "results" { name = "terraform-lambda-results" }
resource "aws_sqs_queue" "failures" { name = "terraform-subscription-failures" }
resource "aws_lambda_function" "subscriber" {
  function_name    = "terraform-sns-subscriber"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  timeout          = 10
  memory_size      = 256
  environment { variables = { ENVIRONMENT = var.environment } }
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.subscriber.function_name
  function_version = aws_lambda_function.subscriber.version
}
resource "aws_lambda_permission" "sns" {
  statement_id  = "AllowSNS"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.subscriber.function_name
  qualifier     = aws_lambda_alias.live.name
  principal     = "sns.amazonaws.com"
  source_arn    = aws_sns_topic.events.arn
}
resource "aws_lambda_function_event_invoke_config" "subscriber" {
  function_name          = aws_lambda_function.subscriber.function_name
  qualifier              = aws_lambda_alias.live.name
  maximum_retry_attempts = 0
  destination_config {
    on_success { destination = aws_sqs_queue.results.arn }
    on_failure { destination = aws_sqs_queue.failures.arn }
  }
}
resource "aws_sns_topic_subscription" "subscriber" {
  topic_arn           = aws_sns_topic.events.arn
  protocol            = "lambda"
  endpoint            = aws_lambda_alias.live.arn
  filter_policy_scope = "MessageBody"
  filter_policy       = jsonencode({ environment = [var.environment] })
  redrive_policy      = jsonencode({ deadLetterTargetArn = aws_sqs_queue.failures.arn })
  depends_on          = [aws_lambda_permission.sns]
}
output "topic" { value = aws_sns_topic.events.arn }
output "subscription" { value = aws_sns_topic_subscription.subscriber.arn }
output "function" { value = aws_lambda_function.subscriber.function_name }
output "results" { value = aws_sqs_queue.results.url }
