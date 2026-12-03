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
variable "environment" { default = "development" }
variable "desired_count" { default = 1 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    iam            = lookup(var.service_endpoints, "iam", var.endpoint)
    ec2            = lookup(var.service_endpoints, "ec2", var.endpoint)
    ecs            = lookup(var.service_endpoints, "ecs", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
    cloudwatchlogs = lookup(var.service_endpoints, "logs", var.endpoint)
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
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  volume { name = "scratch" }
  container_definitions = jsonencode([{
    mountPoints = [{ sourceVolume = "scratch", containerPath = "/scratch", readOnly = false }]
    name        = "app"
    image       = "public.ecr.aws/lambda/python:3.11"
    essential   = true
    memory      = 64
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
  name             = "app"
  cluster          = aws_ecs_cluster.app.arn
  task_definition  = aws_ecs_task_definition.app.arn
  desired_count    = var.desired_count
  launch_type      = "FARGATE"
  platform_version = "1.4.0"
  network_configuration {
    subnets          = [aws_subnet.app.id]
    security_groups  = [aws_security_group.app.id]
    assign_public_ip = true
  }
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


data "aws_iam_role" "ecs" {
  count      = contains(keys(var.service_endpoints), "iam") ? 1 : 0
  name       = "AWSServiceRoleForECS"
  depends_on = [aws_ecs_cluster.app]
}
output "service_role_arn" { value = try(data.aws_iam_role.ecs[0].arn, null) }
