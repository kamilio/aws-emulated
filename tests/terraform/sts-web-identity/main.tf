terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "role_arn" { type = string }
variable "token_file" { type = string }
variable "label" { default = "initial" }
provider "aws" {
  region                  = "us-east-1"
  skip_metadata_api_check = true
  assume_role_with_web_identity {
    role_arn                = var.role_arn
    session_name            = "terraform-web-identity"
    web_identity_token_file = var.token_file
  }
  endpoints {
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
    sqs = lookup(var.service_endpoints, "sqs", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
data "aws_caller_identity" "current" {}
resource "aws_sqs_queue" "application" {
  name                       = "terraform-web-identity"
  visibility_timeout_seconds = var.label == "initial" ? 30 : 45
  tags                       = { Stage = var.label }
}
output "account" { value = data.aws_caller_identity.current.account_id }
output "identity" { value = data.aws_caller_identity.current.arn }
output "queue" { value = aws_sqs_queue.application.url }
