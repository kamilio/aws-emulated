terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
variable "environment" { default = "development" }
variable "desired_count" { default = 1 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ecs            = local.endpoints.ecs
    sts            = local.endpoints.sts
    cloudwatchlogs = local.endpoints.logs
    cloudwatch     = local.endpoints.cloudwatch
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_ecs_cluster" "app" {
  name = "local-service"
  tags = { Environment = var.environment }
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "/ecs/local-service"
  retention_in_days = 7
  tags              = { Environment = var.environment }
}
resource "aws_ecs_task_definition" "app" {
  family                   = "local-service"
  network_mode             = "bridge"
  requires_compatibilities = ["EC2"]
  cpu                      = "256"
  memory                   = "128"
  container_definitions = jsonencode([{
    name        = "app"
    image       = "public.ecr.aws/lambda/python:3.11"
    essential   = true
    memory      = 64
    stopTimeout = 2
    entryPoint  = ["python3", "-u", "-c"]
    command     = ["import http.server,os;print(os.environ['ENVIRONMENT'],flush=True);http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
    healthCheck = {
      command  = ["CMD", "python3", "-c", "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8080')"]
      interval = 5
      timeout  = 10
      retries  = 1
    }
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.app.name
        awslogs-region        = "us-east-1"
        awslogs-stream-prefix = "service"
      }
    }
    environment  = [{ name = "ENVIRONMENT", value = var.environment }]
    portMappings = [{ containerPort = 8080, protocol = "tcp" }]
  }])
  tags = { Environment = var.environment }
}
resource "aws_ecs_service" "app" {
  name                               = "app"
  cluster                            = aws_ecs_cluster.app.arn
  task_definition                    = aws_ecs_task_definition.app.arn
  desired_count                      = var.desired_count
  launch_type                        = "EC2"
  propagate_tags                     = "SERVICE"
  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 100
  health_check_grace_period_seconds  = var.environment == "development" ? 15 : 5
  wait_for_steady_state              = true
  availability_zone_rebalancing      = "DISABLED"
  tags                               = { Environment = var.environment }
  timeouts {
    create = "2m"
    update = "2m"
    delete = "2m"
  }
}
output "cluster_arn" { value = aws_ecs_cluster.app.arn }
output "definition_arn" { value = aws_ecs_task_definition.app.arn }
output "service_arn" { value = aws_ecs_service.app.id }

resource "aws_cloudwatch_metric_alarm" "memory" {
  alarm_name          = "local-service-memory"
  namespace           = "AWS/ECS"
  metric_name         = "MemoryUtilization"
  statistic           = "Average"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = var.environment == "development" ? 0 : 1
  treat_missing_data  = "notBreaching"
  dimensions = {
    ClusterName = aws_ecs_cluster.app.name
    ServiceName = aws_ecs_service.app.name
  }
  tags = { Environment = var.environment }
}
