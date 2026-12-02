terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "encryption" { default = "first" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatchlogs = lookup(var.service_endpoints, "logs", var.endpoint)
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
  }
}
resource "aws_kms_key" "first" {
  description             = "Logs original key"
  deletion_window_in_days = 7
}
resource "aws_kms_key" "second" {
  description             = "Logs replacement key"
  deletion_window_in_days = 7
}
locals {
  keys = {
    first  = aws_kms_key.first.arn
    second = aws_kms_key.second.arn
    none   = null
  }
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "terraform-encrypted-logs"
  retention_in_days = 7
  kms_key_id        = local.keys[var.encryption]
  tags              = { Environment = "development" }
}
resource "aws_cloudwatch_log_stream" "app" {
  name           = "app"
  log_group_name = aws_cloudwatch_log_group.app.name
}
output "name" { value = aws_cloudwatch_log_group.app.name }
output "arn" { value = aws_cloudwatch_log_group.app.arn }
output "key" { value = local.keys[var.encryption] }
