terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "capacity" { default = 0 }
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
    cloudwatch             = lookup(var.service_endpoints, "cloudwatch", var.endpoint)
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
  max_capacity       = 5
  tags               = { Environment = var.environment }
}

variable "target" { default = 50 }
variable "disable_scale_in" { default = false }
resource "aws_appautoscaling_policy" "app" {
  name               = "track"
  service_namespace  = aws_appautoscaling_target.app.service_namespace
  scalable_dimension = aws_appautoscaling_target.app.scalable_dimension
  resource_id        = aws_appautoscaling_target.app.resource_id
  policy_type        = "TargetTrackingScaling"
  target_tracking_scaling_policy_configuration {
    target_value       = var.target
    disable_scale_in   = var.disable_scale_in
    scale_in_cooldown  = 300
    scale_out_cooldown = 300
    customized_metric_specification {
      namespace   = "TrackingTests"
      metric_name = "Requests"
      statistic   = "Average"
      dimensions {
        name  = "Service"
        value = "web"
      }
    }
  }
}
