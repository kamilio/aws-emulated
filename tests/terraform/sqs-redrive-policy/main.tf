terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.70.0"
    }
  }
}
variable "endpoint" { type = string }
variable "permission" {
  type    = string
  default = "byQueue"
}
variable "max_receive_count" {
  type    = number
  default = 1
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    sqs = var.endpoint
  }
}
resource "aws_sqs_queue" "jobs" {
  name                       = "terraform-redrive-jobs"
  visibility_timeout_seconds = 0
}
resource "aws_sqs_queue" "dead" {
  name                       = "terraform-redrive-dead"
  visibility_timeout_seconds = 0
}
resource "aws_sqs_queue_redrive_allow_policy" "dead" {
  queue_url = aws_sqs_queue.dead.id
  redrive_allow_policy = jsonencode(merge(
    { redrivePermission = var.permission },
    var.permission == "byQueue" ? { sourceQueueArns = [aws_sqs_queue.jobs.arn] } : {}
  ))
}
resource "aws_sqs_queue_redrive_policy" "jobs" {
  queue_url = aws_sqs_queue.jobs.id
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dead.arn
    maxReceiveCount     = var.max_receive_count
  })
  depends_on = [aws_sqs_queue_redrive_allow_policy.dead]
}
output "source" { value = aws_sqs_queue.jobs.id }
output "dead" { value = aws_sqs_queue.dead.id }
output "dead_arn" { value = aws_sqs_queue.dead.arn }

resource "aws_sqs_queue_policy" "jobs" {
  queue_url = aws_sqs_queue.jobs.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "LocalSend"
      Effect    = "Allow"
      Principal = "*"
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.jobs.arn
    }]
  })
}
