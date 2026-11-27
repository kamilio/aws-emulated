terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "fifo" { default = false }
variable "environment" { default = "development" }
variable "visibility" { default = 30 }
variable "delay" { default = 0 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    sqs = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
module "queue" {
  source  = "terraform-aws-modules/sqs/aws"
  version = "5.2.2"

  name                        = "local-production-module"
  fifo_queue                  = var.fifo
  content_based_deduplication = var.fifo ? true : null
  create_dlq                  = true
  redrive_policy              = { maxReceiveCount = 2 }
  visibility_timeout_seconds  = var.visibility
  delay_seconds               = var.delay
  tags                        = { Environment = var.environment }
}
output "queue" { value = module.queue.queue_url }
output "dead_letter_arn" { value = module.queue.dead_letter_queue_arn }
