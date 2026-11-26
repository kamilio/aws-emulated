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
resource "aws_sfn_activity" "work" {
  name = "terraform-activity"
  tags = { Team = var.environment }
  encryption_configuration { type = "AWS_OWNED_KEY" }
}
resource "aws_sfn_state_machine" "workflow" {
  name     = "activity-workflow"
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  definition = jsonencode({
    StartAt = "Each"
    States = {
      Each = {
        Type = "Map", MaxConcurrency = 2, End = true
        ItemProcessor = {
          StartAt = "Work"
          States = {
            Work = {
              Type             = "Task", Resource = aws_sfn_activity.work.arn, End = true
              Parameters       = { "value.$" = "$", environment = var.environment }
              HeartbeatSeconds = 20
              TimeoutSeconds   = 60
            }
          }
        }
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
output "activity" { value = aws_sfn_activity.work.arn }
output "machine" { value = aws_sfn_state_machine.workflow.arn }
output "version" { value = aws_sfn_state_machine.workflow.state_machine_version_arn }
output "alias" { value = aws_sfn_alias.live.arn }
