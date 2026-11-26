terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "capacity" { default = 2 }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    applicationautoscaling = var.endpoint
    ecs                    = var.endpoint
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
