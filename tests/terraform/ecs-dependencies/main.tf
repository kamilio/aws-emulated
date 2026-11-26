terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "desired_count" { default = 1 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ecs            = var.endpoint
    sts            = var.endpoint
    cloudwatchlogs = var.endpoint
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
  volume {
    name = "initialized"
    docker_volume_configuration {
      scope         = "task"
      driver        = "local"
      autoprovision = false
      labels        = { Environment = var.environment }
    }
  }
  container_definitions = jsonencode([{
    name             = "app"
    image            = "public.ecr.aws/lambda/python:3.11"
    essential        = true
    memory           = 64
    entryPoint       = ["python3", "-u", "-c"]
    command          = ["import http.server,os;print(os.environ['ENVIRONMENT'],flush=True);http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
    mountPoints      = [{ sourceVolume = "initialized", containerPath = "/data", readOnly = true }]
    workingDirectory = "/data"
    dependsOn        = [{ containerName = "initialize", condition = "SUCCESS" }]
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
    }, {
    name         = "initialize"
    image        = "public.ecr.aws/lambda/python:3.11"
    essential    = false
    memory       = 64
    entryPoint   = ["python3", "-u", "-c"]
    command      = ["import os;open('/data/index.html','w').write(os.environ['ENVIRONMENT']);print('initialize '+os.environ['ENVIRONMENT'],flush=True)"]
    environment  = [{ name = "ENVIRONMENT", value = var.environment }]
    mountPoints  = [{ sourceVolume = "initialized", containerPath = "/data", readOnly = false }]
    startTimeout = 30
    stopTimeout  = 2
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
