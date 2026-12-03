terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    pipes          = var.endpoints["pipes"]
    sqs            = var.endpoints["sqs"]
    sts            = var.endpoints["sts"]
    cloudwatchlogs = var.endpoints["logs"]
    kms            = var.endpoints["kms"]
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_sqs_queue" "source" {
  name = "pipe-source"
  tags = { Revision = var.revision }
}
resource "aws_sqs_queue" "target" {
  name = "pipe-target"
  tags = { Revision = var.revision }
}
resource "aws_kms_key" "logs" { deletion_window_in_days = 7 }
resource "aws_cloudwatch_log_group" "execution" {
  for_each          = toset(["one", "two"])
  name              = "/pipes/${each.key}"
  retention_in_days = 1
  kms_key_id        = aws_kms_key.logs.arn
  tags              = { Revision = var.revision }
}
resource "aws_pipes_pipe" "events" {
  name          = "local-events"
  description   = "Queue events ${var.revision}"
  role_arn      = "arn:aws:iam::000000000000:role/pipes"
  source        = aws_sqs_queue.source.arn
  target        = aws_sqs_queue.target.arn
  desired_state = "RUNNING"
  log_configuration {
    level                  = var.revision == "one" ? "TRACE" : "INFO"
    include_execution_data = var.revision == "one" ? ["ALL"] : []
    cloudwatch_logs_log_destination {
      log_group_arn = aws_cloudwatch_log_group.execution[var.revision].arn
    }
  }
  source_parameters {
    filter_criteria {
      filter { pattern = jsonencode({ body = { kind = ["keep"] } }) }
    }
    sqs_queue_parameters {
      batch_size                         = 2
      maximum_batching_window_in_seconds = 1
    }
  }
  target_parameters {
    input_template = "{\"revision\":\"${var.revision}\",\"value\":<$.body.value>}"
  }
  tags = { Revision = var.revision }
}
output "source" { value = aws_sqs_queue.source.id }
output "target" { value = aws_sqs_queue.target.id }
output "pipe" { value = aws_pipes_pipe.events.name }

output "log_groups" { value = { for key, group in aws_cloudwatch_log_group.execution : key => group.name } }
