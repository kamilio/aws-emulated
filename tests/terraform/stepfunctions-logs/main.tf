terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "include_data" { default = true }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    sfn            = lookup(var.service_endpoints, "states", var.endpoint)
    cloudwatchlogs = lookup(var.service_endpoints, "logs", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cloudwatch_log_group" "workflow" {
  name              = "workflow-explicit"
  retention_in_days = 7
  tags              = { Environment = var.environment }
}
resource "aws_sfn_state_machine" "workflow" {
  for_each = toset(["STANDARD", "EXPRESS"])
  name     = "logged-${lower(each.key)}"
  type     = each.key
  role_arn = "arn:aws:iam::000000000000:role/workflows"
  publish  = true
  definition = jsonencode({
    StartAt = "Result"
    States  = { Result = { Type = "Pass", Parameters = { "order.$" = "$.order", environment = var.environment }, End = true } }
  })
  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.workflow.arn}:*"
    include_execution_data = var.include_data
    level                  = "ALL"
  }
  tags = { Environment = var.environment }
}
resource "aws_sfn_state_machine" "automatic" {
  name       = "logged-automatic"
  role_arn   = "arn:aws:iam::000000000000:role/workflows"
  definition = jsonencode({ StartAt = "Done", States = { Done = { Type = "Pass", End = true } } })
}
output "machines" { value = { for kind, machine in aws_sfn_state_machine.workflow : kind => machine.arn } }
output "versions" { value = { for kind, machine in aws_sfn_state_machine.workflow : kind => machine.state_machine_version_arn } }
output "automatic" { value = aws_sfn_state_machine.automatic.arn }
output "log_group" { value = aws_cloudwatch_log_group.workflow.name }
