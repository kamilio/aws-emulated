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
  name                       = "rust-terraform-jobs"
  visibility_timeout_seconds = var.visibility
  message_retention_seconds  = 86400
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
