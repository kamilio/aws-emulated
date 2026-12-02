terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "service_endpoints" { type = map(string) }
variable "environment" { default = "development" }
provider "aws" {
  region                  = "us-east-1"
  skip_metadata_api_check = true
  endpoints {
    iam            = var.service_endpoints["iam"]
    sts            = var.service_endpoints["sts"]
    sqs            = var.service_endpoints["sqs"]
    cloudwatchlogs = var.service_endpoints["logs"]
  }
  default_tags { tags = { Environment = var.environment } }
}
data "aws_caller_identity" "current" {}
resource "aws_sqs_queue" "app" {
  name = "independent-identity"
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "/independent-identity"
  retention_in_days = 3
}
output "account" { value = data.aws_caller_identity.current.account_id }
output "caller" { value = data.aws_caller_identity.current.arn }
output "queue_url" { value = aws_sqs_queue.app.url }
output "log_arn" { value = aws_cloudwatch_log_group.app.arn }
