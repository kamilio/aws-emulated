terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "sqs_endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "environment" { default = "development" }
variable "access_key" { type = string }
variable "secret" {
  type      = string
  sensitive = true
}
variable "kms_key_arn" { type = string }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = var.access_key
  secret_key                  = var.secret
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    sqs = var.sqs_endpoint
    sts = var.sts_endpoint
  }
  default_tags { tags = { Environment = var.environment } }
}
resource "aws_sqs_queue" "jobs" {
  name                       = "authorized-jobs"
  visibility_timeout_seconds = 10
  kms_master_key_id          = var.kms_key_arn
}
output "queue_url" { value = aws_sqs_queue.jobs.url }
