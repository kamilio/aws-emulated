terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}

variable "discovery_file" { type = string }
variable "environment" { default = "development" }
locals { endpoints = jsondecode(file(var.discovery_file)).services }

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3  = local.endpoints.s3
    sqs = local.endpoints.sqs
  }
  default_tags { tags = { Environment = var.environment } }
}

resource "aws_s3_bucket" "app" {
  bucket        = "standalone-application"
  force_destroy = true
}
resource "aws_s3_object" "config" {
  bucket  = aws_s3_bucket.app.id
  key     = "config.txt"
  content = "independent services"
}
resource "aws_sqs_queue" "jobs" {
  name                       = "standalone-jobs"
  visibility_timeout_seconds = 10
}
output "queue_url" { value = aws_sqs_queue.jobs.url }

resource "aws_s3_bucket_notification" "events" {
  bucket = aws_s3_bucket.app.id
  queue {
    id            = "independent-queue"
    queue_arn     = aws_sqs_queue.jobs.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "${var.environment}/"
  }
}
