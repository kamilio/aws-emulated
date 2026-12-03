terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "capacity" { default = 2 }
variable "verify_roles" { default = false }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    applicationautoscaling = lookup(var.service_endpoints, "application-autoscaling", var.endpoint)
    ecs                    = var.endpoint
    iam                    = lookup(var.service_endpoints, "iam", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_ecs_cluster" "app" { name = "app" }
resource "aws_ecs_task_definition" "app" {
  family       = "app"
  network_mode = "bridge"
  container_definitions = jsonencode([{
    name        = "web"
    image       = "public.ecr.aws/lambda/python:3.11"
    memory      = 64
    stopTimeout = 1
    entryPoint  = ["python3", "-u", "-c"]
    command     = ["import http.server;http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
    healthCheck = {
      command  = ["CMD", "python3", "-c", "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8080')"]
      interval = 5
      timeout  = 2
      retries  = 2
    }
  }])
}
resource "aws_ecs_service" "app" {
  name                          = "web"
  cluster                       = aws_ecs_cluster.app.arn
  task_definition               = aws_ecs_task_definition.app.arn
  desired_count                 = 0
  launch_type                   = "EC2"
  wait_for_steady_state         = true
  force_delete                  = true
  availability_zone_rebalancing = "DISABLED"
  lifecycle { ignore_changes = [desired_count] }
}
resource "aws_appautoscaling_target" "app" {
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${aws_ecs_cluster.app.name}/${aws_ecs_service.app.name}"
  min_capacity       = var.capacity
  max_capacity       = var.capacity
  tags               = { Environment = var.environment }
}
variable "schedule" { default = "cron(0 9 * * ? *)" }
variable "timezone" { default = "America/New_York" }
variable "schedule_start" { default = "2099-01-01T00:00:00Z" }
variable "schedule_end" { default = "2099-03-01T00:00:00Z" }
resource "aws_appautoscaling_scheduled_action" "app" {
  name               = "business-hours"
  service_namespace  = aws_appautoscaling_target.app.service_namespace
  scalable_dimension = aws_appautoscaling_target.app.scalable_dimension
  resource_id        = aws_appautoscaling_target.app.resource_id
  schedule           = var.schedule
  timezone           = var.timezone
  start_time         = var.schedule_start
  end_time           = var.schedule_end
  scalable_target_action {
    min_capacity = var.capacity + 1
    max_capacity = var.capacity + 1
  }
}

data "aws_iam_role" "scaling" {
  count      = var.verify_roles ? 1 : 0
  name       = "AWSServiceRoleForApplicationAutoScaling_ECSService"
  depends_on = [aws_appautoscaling_target.app]
}
output "scaling_role_id" { value = var.verify_roles ? data.aws_iam_role.scaling[0].unique_id : null }
