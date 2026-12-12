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
    iam       = lookup(var.service_endpoints, "iam", var.endpoint)
    scheduler = lookup(var.service_endpoints, "scheduler", var.endpoint)
    ecs       = lookup(var.service_endpoints, "ecs", var.endpoint)
    sts       = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_ecs_cluster" "jobs" { name = "app" }
resource "aws_ecs_task_definition" "job" {
  family       = "scheduled"
  network_mode = "bridge"
  container_definitions = jsonencode([{
    name        = "web"
    image       = "public.ecr.aws/lambda/python:3.11"
    memory      = 64
    stopTimeout = 1
    entryPoint  = ["python3", "-u", "-c"]
    command     = ["import http.server,os; print(os.environ['ENVIRONMENT'],flush=True); http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
  }])
  tags = { Component = "scheduled-job" }
}
resource "aws_scheduler_schedule" "job" {
  depends_on          = [aws_iam_role_policy.scheduler]
  name                = "ecs-job"
  schedule_expression = "rate(1 hour)"
  start_date          = var.start_date
  state               = var.enabled ? "ENABLED" : "DISABLED"
  flexible_time_window { mode = "OFF" }
  target {
    arn      = aws_ecs_cluster.jobs.arn
    role_arn = aws_iam_role.scheduler.arn
    ecs_parameters {
      task_definition_arn = aws_ecs_task_definition.job.arn
      task_count          = 2
      launch_type         = "EC2"
      group               = "scheduled-jobs"
      propagate_tags      = "TASK_DEFINITION"
      tags                = { Environment = var.environment }
    }
    input = jsonencode({ containerOverrides = [{ name = "web", environment = [{ name = "ENVIRONMENT", value = var.environment }] }] })
  }
}
resource "aws_iam_role" "scheduler" {
  name = "scheduled-ecs-execution"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "scheduler.amazonaws.com" }
  }] })
}
resource "aws_iam_role_policy" "scheduler" {
  role = aws_iam_role.scheduler.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = "ecs:RunTask", Resource = aws_ecs_task_definition.job.arn,
      Condition = { ArnEquals = { "ecs:cluster" = aws_ecs_cluster.jobs.arn } } },
    { Effect = "Allow", Action = "ecs:TagResource", Resource = "*",
      Condition = { StringEquals = { "ecs:CreateAction" = "RunTask" } } }
  ] })
}
output "schedule" { value = aws_scheduler_schedule.job.arn }
output "cluster" { value = aws_ecs_cluster.jobs.arn }
