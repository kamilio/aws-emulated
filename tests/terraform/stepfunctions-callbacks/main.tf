terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "heartbeat" {
  type    = number
  default = 10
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
resource "aws_sqs_queue" "work" { name = "workflow-callbacks" }
resource "aws_sfn_state_machine" "workflow" {
  name     = "callback-workflow"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  definition = jsonencode({
    StartAt = "Work"
    States = {
      Work = {
        Type = "Task", Resource = "arn:aws:states:::sqs:sendMessage.waitForTaskToken", End = true
        Parameters = {
          QueueUrl    = aws_sqs_queue.work.url
          MessageBody = { "token.$" = "$$.Task.Token", "value.$" = "$", environment = var.environment }
        }
        HeartbeatSeconds = var.heartbeat
        TimeoutSeconds   = 60
        ResultPath       = "$.result"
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
output "queue" { value = aws_sqs_queue.work.url }
