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
    sfn = var.endpoint
    sqs = var.endpoint
    sts = var.endpoint
  }
}
resource "aws_sqs_queue" "results" { name = "nested-results" }
resource "aws_sfn_state_machine" "child" {
  name     = "nested-child"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  definition = jsonencode({
    StartAt = "Pause"
    States = {
      Pause = { Type = "Wait", Seconds = 1, Next = "Result" }
      Result = {
        Type       = "Pass", Next = "Send"
        Parameters = { "value.$" = "$", environment = var.environment }
      }
      Send = {
        Type       = "Task", Resource = "arn:aws:states:::sqs:sendMessage", End = true
        Parameters = { QueueUrl = aws_sqs_queue.results.url, "MessageBody.$" = "States.JsonToString($)" }
        ResultPath = null
      }
    }
  })
}
resource "aws_sfn_alias" "child" {
  name = "live"
  routing_configuration {
    state_machine_version_arn = aws_sfn_state_machine.child.state_machine_version_arn
    weight                    = 100
  }
}
resource "aws_sfn_state_machine" "parent" {
  name     = "nested-parent"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  definition = jsonencode({
    StartAt = "Each"
    States = {
      Each = {
        Type = "Map", MaxConcurrency = 2, End = true
        ItemProcessor = {
          StartAt = "Run"
          States = {
            Run = {
              Type       = "Task", Resource = "arn:aws:states:::states:startExecution.sync:2", End = true
              Parameters = { StateMachineArn = aws_sfn_alias.child.arn, "Input.$" = "$" }
              OutputPath = "$.Output"
            }
          }
        }
      }
    }
  })
}
output "parent" { value = aws_sfn_state_machine.parent.arn }
output "parent_version" { value = aws_sfn_state_machine.parent.state_machine_version_arn }
output "child" { value = aws_sfn_state_machine.child.arn }
output "child_version" { value = aws_sfn_state_machine.child.state_machine_version_arn }
output "child_alias" { value = aws_sfn_alias.child.arn }
output "queue" { value = aws_sqs_queue.results.url }
