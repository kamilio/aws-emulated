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
    scheduler = lookup(var.service_endpoints, "scheduler", var.endpoint)
    sqs       = lookup(var.service_endpoints, "sqs", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_scheduler_schedule_group" "jobs" {
  name = "scheduled-jobs"
  tags = { Environment = var.environment }
}
resource "aws_sqs_queue" "work" { name = "scheduled-work" }
resource "aws_sqs_queue" "dead" { name = "scheduled-dead" }
resource "aws_scheduler_schedule" "work" {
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
    role_arn = "arn:aws:iam::000000000000:role/scheduler"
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
