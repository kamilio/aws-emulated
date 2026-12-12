terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "encrypt_queues" {
  type    = bool
  default = false
}
variable "environment" { default = "development" }
variable "enabled" { default = false }
variable "start_date" {
  type    = string
  default = null
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam       = lookup(var.service_endpoints, "iam", var.endpoint)
    scheduler = lookup(var.service_endpoints, "scheduler", var.endpoint)
    sqs       = lookup(var.service_endpoints, "sqs", var.endpoint)
    kms       = lookup(var.service_endpoints, "kms", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_scheduler_schedule_group" "jobs" {
  name = "scheduled-jobs"
  tags = { Environment = var.environment }
}
resource "aws_sqs_queue" "work" {
  name              = "scheduled-work"
  kms_master_key_id = var.encrypt_queues ? aws_kms_key.queues[0].arn : null
}
resource "aws_sqs_queue" "dead" {
  name              = "scheduled-dead"
  kms_master_key_id = var.encrypt_queues ? aws_kms_key.queues[0].arn : null
}
resource "aws_iam_role" "scheduler" {
  name = "scheduled-work-execution"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "scheduler.amazonaws.com" }
    Condition = { ArnEquals = { "aws:SourceArn" = aws_scheduler_schedule_group.jobs.arn } }
  }] })
}
resource "aws_iam_role_policy" "scheduler" {
  role = aws_iam_role.scheduler.id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat([{
    Effect = "Allow", Action = "sqs:SendMessage", Resource = [aws_sqs_queue.work.arn, aws_sqs_queue.dead.arn]
  }], var.encrypt_queues ? [{
    Effect = "Allow", Action = ["kms:GenerateDataKey", "kms:Decrypt"], Resource = aws_kms_key.queues[*].arn
  }] : []) })
}
resource "aws_scheduler_schedule" "work" {
  depends_on                   = [aws_iam_role_policy.scheduler]
  name                         = "hourly-work"
  group_name                   = aws_scheduler_schedule_group.jobs.name
  description                  = "Local scheduled application job"
  schedule_expression          = "rate(1 hour)"
  schedule_expression_timezone = "America/New_York"
  start_date                   = var.start_date
  state                        = var.enabled ? "ENABLED" : "DISABLED"
  flexible_time_window { mode = "OFF" }
  target {
    arn      = aws_sqs_queue.work.arn
    role_arn = aws_iam_role.scheduler.arn
    input = jsonencode({
      environment = var.environment
      schedule    = "<aws.scheduler.schedule-arn>"
      attempt     = "<aws.scheduler.attempt-number>"
    })
    dead_letter_config { arn = aws_sqs_queue.dead.arn }
    retry_policy {
      maximum_event_age_in_seconds = 120
      maximum_retry_attempts       = 2
    }
  }
}
output "schedule" { value = aws_scheduler_schedule.work.arn }
output "group" { value = aws_scheduler_schedule_group.jobs.arn }
output "queue" { value = aws_sqs_queue.work.url }

resource "aws_kms_key" "queues" {
  count       = var.encrypt_queues ? 1 : 0
  description = "Scheduler queues for ${var.environment}"
}
output "queue_key_arn" { value = var.encrypt_queues ? aws_kms_key.queues[0].arn : null }
output "dead_queue" { value = aws_sqs_queue.dead.url }
