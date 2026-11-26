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
  endpoints { sfn = var.endpoint }
}
resource "aws_sfn_state_machine" "worker" {
  name     = "callback-sdk-worker"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  definition = jsonencode({
    StartAt = "Heartbeat"
    States = {
      Heartbeat = {
        Type       = "Task", Resource = "arn:aws:states:::aws-sdk:sfn:sendTaskHeartbeat", Next = "Pause"
        Parameters = { "TaskToken.$" = "$.token" }, ResultPath = null
      }
      Pause = { Type = "Wait", Seconds = 1, Next = "Reply" }
      Reply = {
        Type       = "Task", Resource = "arn:aws:states:::aws-sdk:sfn:sendTaskSuccess", End = true
        Parameters = { "TaskToken.$" = "$.token", Output = { "value.$" = "$.value", environment = var.environment } }
      }
    }
  })
}
resource "aws_sfn_state_machine" "parent" {
  name     = "callback-sdk-parent"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  definition = jsonencode({
    StartAt = "Run"
    States = {
      Run = {
        Type = "Task", Resource = "arn:aws:states:::states:startExecution.waitForTaskToken", End = true
        Parameters = {
          StateMachineArn = aws_sfn_state_machine.worker.state_machine_version_arn
          Input           = { "token.$" = "$$.Task.Token", "value.$" = "$" }
        }
        HeartbeatSeconds = 30, TimeoutSeconds = 60
      }
    }
  })
}
resource "aws_sfn_alias" "live" {
  name = "live"
  routing_configuration {
    state_machine_version_arn = aws_sfn_state_machine.parent.state_machine_version_arn
    weight                    = 100
  }
}
output "worker" { value = aws_sfn_state_machine.worker.arn }
output "parent" { value = aws_sfn_state_machine.parent.arn }
output "version" { value = aws_sfn_state_machine.parent.state_machine_version_arn }
output "alias" { value = aws_sfn_alias.live.arn }
