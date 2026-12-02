terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.70.0"
    }
  }
}

variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}

variable "kms_endpoint" {
  type    = string
  default = ""
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2   = var.endpoint
    kafka = var.endpoint
    sqs   = var.endpoint
    kms   = var.kms_endpoint == "" ? var.endpoint : var.kms_endpoint
    sts   = var.endpoint
  }
  default_tags {
    tags = { Environment = "local" }
  }
}

resource "aws_sqs_queue" "dead_letter" {
  name = "rust-terraform-dead-letter"
}

resource "aws_sqs_queue" "jobs" {
  name                              = "rust-terraform-jobs"
  visibility_timeout_seconds        = var.visibility
  message_retention_seconds         = 86400
  sqs_managed_sse_enabled           = var.enable_kms ? null : true
  kms_master_key_id                 = var.enable_kms ? aws_kms_key.queue[0].arn : null
  kms_data_key_reuse_period_seconds = var.enable_kms ? var.key_reuse_seconds : null
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dead_letter.arn
    maxReceiveCount     = 3
  })
}


variable "visibility" {
  type    = number
  default = 10
}

output "queue_url" {
  value = aws_sqs_queue.jobs.url
}

variable "enable_kms" {
  type    = bool
  default = false
}
variable "key_reuse_seconds" {
  type    = number
  default = 300
}
resource "aws_kms_key" "queue" {
  count                   = var.enable_kms ? 1 : 0
  description             = "Queue encryption"
  deletion_window_in_days = 7
}
resource "aws_sqs_queue" "default_kms" {
  count             = var.enable_kms ? 1 : 0
  name              = "rust-terraform-default-kms"
  kms_master_key_id = "alias/aws/sqs"
}
output "default_kms_url" {
  value = var.enable_kms ? aws_sqs_queue.default_kms[0].url : null
}

resource "aws_sqs_queue_policy" "jobs" {
  queue_url = aws_sqs_queue.jobs.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "TerraformWriter"
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::111111111111:root" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.jobs.arn
    }]
  })
}


data "aws_sqs_queues" "application" {
  queue_name_prefix = "rust-terraform-"
  depends_on        = [aws_sqs_queue.jobs, aws_sqs_queue.dead_letter, aws_sqs_queue.default_kms]
}

output "discovered_queue_urls" {
  value = data.aws_sqs_queues.application.queue_urls
}
