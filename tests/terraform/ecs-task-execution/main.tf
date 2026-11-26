terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ecs = var.endpoint
  }
}
resource "aws_ecs_cluster" "jobs" { name = "app" }
resource "aws_ecs_task_definition" "job" {
  family       = "standalone"
  network_mode = "bridge"
  container_definitions = jsonencode([{
    name        = "web"
    image       = "public.ecr.aws/lambda/python:3.11"
    memory      = 64
    stopTimeout = 1
    entryPoint  = ["python3", "-u", "-c"]
    command     = ["import http.server,os; print(os.environ['ENVIRONMENT'],flush=True); http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
  }])
  tags = { Component = "standalone-job" }
}
data "aws_ecs_task_execution" "job" {
  cluster         = aws_ecs_cluster.jobs.arn
  task_definition = aws_ecs_task_definition.job.arn
  client_token    = "local-job-${var.environment}"
  desired_count   = 1
  launch_type     = "EC2"
  propagate_tags  = "TASK_DEFINITION"
  tags            = { Environment = var.environment }
  overrides {
    cpu    = "256"
    memory = "128"
    container_overrides {
      name               = "web"
      command            = jsondecode(aws_ecs_task_definition.job.container_definitions)[0].command
      cpu                = 128
      memory             = 64
      memory_reservation = 32
      environment {
        key   = "ENVIRONMENT"
        value = var.environment
      }
    }
  }
}
output "tasks" { value = data.aws_ecs_task_execution.job.task_arns }
