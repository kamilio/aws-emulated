terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "logs_endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "updated" { default = false }
variable "replace_class" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cloudwatchlogs = var.logs_endpoint
    sts            = var.sts_endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cloudwatch_log_group" "group" {
  for_each = {
    standard   = var.replace_class ? "DELIVERY" : "STANDARD"
    infrequent = "INFREQUENT_ACCESS"
    delivery   = "DELIVERY"
  }
  name              = format("/classes/%s", each.key)
  log_group_class   = each.value
  retention_in_days = var.updated ? 14 : 7
  tags              = { Environment = var.updated ? "updated" : "development" }
}
resource "aws_cloudwatch_log_stream" "stream" {
  for_each       = aws_cloudwatch_log_group.group
  name           = "output"
  log_group_name = each.value.name
  lifecycle { replace_triggered_by = [aws_cloudwatch_log_group.group[each.key].log_group_class] }
}
