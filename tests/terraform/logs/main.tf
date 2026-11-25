terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "retention" { default = 3 }
variable "environment" { default = "development" }
variable "protected" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatchlogs = var.endpoint
    sts            = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cloudwatch_log_group" "app" {
  name                        = "/aws-emulated/application"
  retention_in_days           = var.retention
  log_group_class             = "STANDARD"
  deletion_protection_enabled = var.protected
  tags                        = { Environment = var.environment }
}
resource "aws_cloudwatch_log_stream" "app" {
  name           = "application"
  log_group_name = aws_cloudwatch_log_group.app.name
}
output "group_name" { value = aws_cloudwatch_log_group.app.name }
output "group_arn" { value = aws_cloudwatch_log_group.app.arn }
output "stream_name" { value = aws_cloudwatch_log_stream.app.name }
