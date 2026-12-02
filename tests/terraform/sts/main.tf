terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}
variable "retention" {
  type    = number
  default = 3600
}
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
provider "aws" {
  alias                   = "app"
  region                  = "us-east-1"
  access_key              = "test"
  secret_key              = "test"
  skip_metadata_api_check = true
  allowed_account_ids     = ["111222333444"]
  endpoints {
    sqs = lookup(var.service_endpoints, "sqs", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  assume_role {
    role_arn            = "arn:aws:iam::111222333444:role/rust-terraform-assumed-role"
    session_name        = "terraform-application"
    duration            = "15m"
    external_id         = "local-terraform"
    source_identity     = "terraform"
    tags                = { Team = "local" }
    transitive_tag_keys = ["Team"]
  }
}
data "aws_caller_identity" "app" { provider = aws.app }
resource "aws_sqs_queue" "app" {
  provider                  = aws.app
  name                      = "rust-terraform-role-queue"
  message_retention_seconds = var.retention
  tags                      = { Service = "assumed-role-app" }
}
output "queue_url" { value = aws_sqs_queue.app.url }
output "caller_arn" { value = data.aws_caller_identity.app.arn }
output "account" { value = data.aws_caller_identity.app.account_id }
