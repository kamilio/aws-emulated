terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "insights" { default = "enabled" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ecs = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_ecs_cluster" "app" {
  name = "local-application"
  setting {
    name  = "containerInsights"
    value = var.insights
  }
  configuration {
    execute_command_configuration { logging = "NONE" }
  }
  tags = { Environment = var.environment }
}
resource "aws_ecs_cluster_capacity_providers" "app" {
  cluster_name       = aws_ecs_cluster.app.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
  default_capacity_provider_strategy {
    capacity_provider = "FARGATE"
    base              = 1
    weight            = 1
  }
}
resource "aws_ecs_task_definition" "app" {
  family                   = "local-application"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }
  volume { name = "scratch" }
  container_definitions = jsonencode([{
    name      = "app"
    image     = "public.ecr.aws/lambda/python:3.11"
    essential = true
    entryPoint = ["python3", "-c"]
    command    = ["print('local ECS')"]
    environment = [{ name = "ENVIRONMENT", value = var.environment }]
    mountPoints = [{ sourceVolume = "scratch", containerPath = "/data", readOnly = false }]
    portMappings = [{ containerPort = 8080, protocol = "tcp" }]
  }])
  tags = { Environment = var.environment }
}
output "cluster_arn" { value = aws_ecs_cluster.app.arn }
output "definition_arn" { value = aws_ecs_task_definition.app.arn }
