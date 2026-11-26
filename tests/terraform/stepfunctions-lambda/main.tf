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
    sfn    = var.endpoint
    sts    = var.endpoint
    sqs    = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_lambda_function" "app" {
  function_name    = "rust-terraform-function"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  description      = var.value
  timeout          = 10
  memory_size      = 256
  environment { variables = { GREETING = var.value, WORK_QUEUE = aws_sqs_queue.callbacks.url } }
  tags = { Team = var.value }
}
output "function_name" { value = aws_lambda_function.app.function_name }
output "version" { value = aws_lambda_function.app.version }

resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
resource "aws_sfn_state_machine" "app" {
  name     = "lambda-workflow"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  definition = jsonencode({
    StartAt = "Invoke"
    States = {
      Invoke = {
        Type           = "Task", Resource = "arn:aws:states:::lambda:invoke", End = true
        Parameters     = { FunctionName = aws_lambda_alias.live.arn, "Payload.$" = "$" }
        OutputPath     = "$.Payload"
        TimeoutSeconds = 30
      }
    }
  })
  tags = { Environment = var.value }
}
output "workflow_arn" { value = aws_sfn_state_machine.app.arn }
output "alias_arn" { value = aws_lambda_alias.live.arn }

resource "aws_sqs_queue" "callbacks" { name = "terraform-lambda-callbacks" }
resource "aws_sfn_state_machine" "callback" {
  name     = "lambda-callback-workflow"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  definition = jsonencode({
    StartAt = "Invoke"
    States = {
      Invoke = {
        Type = "Task", Resource = "arn:aws:states:::lambda:invoke.waitForTaskToken", End = true
        Parameters = {
          FunctionName = aws_lambda_alias.live.arn
          Payload      = { "token.$" = "$$.Task.Token", "value.$" = "$" }
        }
        HeartbeatSeconds = 20
        TimeoutSeconds   = 60
      }
    }
  })
}
output "callback_workflow_arn" { value = aws_sfn_state_machine.callback.arn }
output "callback_queue" { value = aws_sqs_queue.callbacks.url }
