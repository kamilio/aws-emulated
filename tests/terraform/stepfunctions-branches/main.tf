terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "concurrency" {
  type    = number
  default = 2
}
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
resource "aws_sqs_queue" "orders" { name = "workflow-orders" }
resource "aws_sfn_state_machine" "workflow" {
  name     = "branching-workflow"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  type     = "STANDARD"
  publish  = true
  definition = jsonencode({
    StartAt = "Together"
    States = {
      Together = {
        Type = "Parallel", End = true
        Branches = [
          {
            StartAt = "Orders"
            States = {
              Orders = {
                Type           = "Map", End = true
                ItemsPath      = "$.orders"
                MaxConcurrency = var.concurrency
                ItemSelector = {
                  "order.$" = "$$.Map.Item.Value", "index.$" = "$$.Map.Item.Index", environment = var.environment
                }
                ItemProcessor = {
                  ProcessorConfig = { Mode = "INLINE" }
                  StartAt         = "Send"
                  States = {
                    Send = {
                      Type           = "Task", Resource = "arn:aws:states:::sqs:sendMessage", End = true
                      Parameters     = { QueueUrl = aws_sqs_queue.orders.url, "MessageBody.$" = "States.JsonToString($)" }
                      ResultSelector = { "id.$" = "$.MessageId" }
                      ResultPath     = "$.delivery"
                    }
                  }
                }
              }
            }
          },
          {
            StartAt = "Pause"
            States = {
              Pause   = { Type = "Wait", Seconds = 1, Next = "Summary" }
              Summary = { Type = "Pass", Result = { environment = var.environment }, End = true }
            }
          }
        ]
        ResultSelector = { "orders.$" = "$[0]", "summary.$" = "$[1]" }
      }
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
output "machine" { value = aws_sfn_state_machine.workflow.arn }
output "version" { value = aws_sfn_state_machine.workflow.state_machine_version_arn }
output "alias" { value = aws_sfn_alias.live.arn }
output "queue" { value = aws_sqs_queue.orders.url }
