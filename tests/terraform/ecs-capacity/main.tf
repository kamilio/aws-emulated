terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "desired_count" { default = 1 }
variable "spot_only" { default = false }
variable "force_deployment" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2 = var.endpoint
    ecs = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_ecs_cluster" "app" {
  name = "local-service"
  tags = { Environment = var.environment }
}
resource "aws_ecs_cluster_capacity_providers" "app" {
  cluster_name       = aws_ecs_cluster.app.name
  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
  default_capacity_provider_strategy {
    capacity_provider = "FARGATE"
    weight            = 1
  }
}
resource "aws_ecs_task_definition" "app" {
  family                   = "local-service"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  container_definitions = jsonencode([{
    name         = "app"
    image        = "public.ecr.aws/lambda/python:3.11"
    essential    = true
    memory       = 64
    entryPoint   = ["python3", "-u", "-c"]
    command      = ["import http.server;http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
    environment  = [{ name = "ENVIRONMENT", value = var.environment }]
    portMappings = [{ containerPort = 8080, protocol = "tcp" }]
  }])
  tags = { Environment = var.environment }
}
resource "aws_ecs_service" "app" {
  name            = "app"
  cluster         = aws_ecs_cluster.app.arn
  task_definition = aws_ecs_task_definition.app.arn
  desired_count   = var.desired_count
  capacity_provider_strategy {
    capacity_provider = "FARGATE"
    base              = var.spot_only ? 0 : 1
    weight            = var.spot_only ? 0 : 1
  }
  capacity_provider_strategy {
    capacity_provider = "FARGATE_SPOT"
    weight            = 1
  }
  force_new_deployment = var.force_deployment
  depends_on           = [aws_ecs_cluster_capacity_providers.app]
  platform_version     = "1.4.0"
  network_configuration {
    subnets          = [aws_subnet.app.id]
    security_groups  = [aws_security_group.app.id]
    assign_public_ip = true
  }
  propagate_tags                     = "SERVICE"
  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 100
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

resource "aws_vpc" "app" { cidr_block = "10.244.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.244.1.0/24"
  availability_zone = "us-east-1a"
}
resource "aws_security_group" "app" {
  vpc_id = aws_vpc.app.id
  name   = "local-fargate"
  ingress {
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
