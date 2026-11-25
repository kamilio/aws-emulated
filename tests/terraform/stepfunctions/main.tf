terraform {
  required_version = ">= 1.15.8"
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
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_sqs_queue" "workflow" { name = "workflow-output" }
resource "aws_sfn_state_machine" "workflow" {
  name     = "workflow"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  type     = "STANDARD"
  publish  = true
  definition = jsonencode({
    StartAt = "Prepare"
    States = {
      Prepare = {
        Type       = "Pass", Next = "Send"
        Parameters = { "input.$" = "$", environment = var.environment }
      }
      Send = {
        Type       = "Task", Resource = "arn:aws:states:::sqs:sendMessage", End = true
        Parameters = { QueueUrl = aws_sqs_queue.workflow.url, "MessageBody.$" = "States.JsonToString($)" }
      }
    }
  })
  logging_configuration {
    level                  = "OFF"
    include_execution_data = false
  }
  tracing_configuration { enabled = false }
  tags = { Environment = var.environment }
}
resource "aws_sfn_alias" "live" {
  name        = "live"
  description = var.environment
  routing_configuration {
    state_machine_version_arn = aws_sfn_state_machine.workflow.state_machine_version_arn
    weight                    = 100
  }
}
output "machine_arn" { value = aws_sfn_state_machine.workflow.arn }
output "alias_arn" { value = aws_sfn_alias.live.arn }
output "queue_url" { value = aws_sqs_queue.workflow.url }
