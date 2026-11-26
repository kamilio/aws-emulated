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
  default_tags { tags = { Environment = "local" } }
}
resource "aws_sfn_state_machine" "workflow" {
  name     = "express-workflow"
  type     = "EXPRESS"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  tags     = { Team = var.environment }
  definition = jsonencode({
    StartAt = "Wait"
    States = {
      Wait = { Type = "Wait", Seconds = 2, Next = "Each" }
      Each = {
        Type = "Map", MaxConcurrency = 2, ItemsPath = "$.values", ResultPath = "$.results", Next = "ReplyIfNeeded"
        ItemProcessor = {
          StartAt = "Work"
          States = {
            Work = {
              Type       = "Pass", End = true
              Parameters = { "value.$" = "$", environment = var.environment }
            }
          }
        }
      }
      ReplyIfNeeded = {
        Type    = "Choice", Default = "Done"
        Choices = [{ Variable = "$.token", IsPresent = true, Next = "Reply" }]
      }
      Reply = {
        Type       = "Task", Resource = "arn:aws:states:::aws-sdk:sfn:sendTaskSuccess", End = true
        Parameters = { "TaskToken.$" = "$.token", "Output.$" = "$.results" }
      }
      Done = { Type = "Pass", OutputPath = "$.results", End = true }
    }
  })
}
resource "aws_sfn_alias" "live" {
  name = "live"
  routing_configuration {
    state_machine_version_arn = aws_sfn_state_machine.workflow.state_machine_version_arn
    weight                    = 100
  }
}
resource "aws_sfn_state_machine" "parent" {
  name     = "express-parent"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  definition = jsonencode({
    StartAt = "Work"
    States = {
      Work = {
        Type = "Task", Resource = "arn:aws:states:::states:startExecution.waitForTaskToken", End = true
        Parameters = {
          StateMachineArn = aws_sfn_alias.live.arn
          Input           = { "values.$" = "$", "token.$" = "$$.Task.Token" }
        }
      }
    }
  })
}
output "machine" { value = aws_sfn_state_machine.workflow.arn }
output "version" { value = aws_sfn_state_machine.workflow.state_machine_version_arn }
output "alias" { value = aws_sfn_alias.live.arn }
output "parent" { value = aws_sfn_state_machine.parent.arn }

resource "aws_sfn_state_machine" "sync_parent" {
  name     = "express-sync-parent"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  definition = jsonencode({
    StartAt = "Work"
    States = {
      Work = {
        Type = "Task", Resource = "arn:aws:states:::aws-sdk:sfn:startSyncExecution", End = true
        Parameters = {
          StateMachineArn = aws_sfn_alias.live.arn
          Name            = "terraform-sync-child"
          Input           = { "values.$" = "$" }
        }
        ResultSelector = { "values.$" = "States.StringToJson($.Output)", "childStatus.$" = "$.Status" }
      }
    }
  })
}
output "sync_parent" { value = aws_sfn_state_machine.sync_parent.arn }
