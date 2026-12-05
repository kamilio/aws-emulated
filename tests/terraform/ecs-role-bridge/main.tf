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
    ecs = lookup(var.service_endpoints, "ecs", var.endpoint)
    iam = lookup(var.service_endpoints, "iam", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_ecs_cluster" "app" {
  name = "local-service"
  tags = { Environment = var.environment }
}
resource "aws_iam_role" "task" {
  name = "local-ecs-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "aws:SourceAccount" = "000000000000" }
        ArnLike      = { "aws:SourceArn" = "arn:aws:ecs:us-east-1:000000000000:task/local-service/*" }
      }
    }]
  })
}
resource "aws_ecs_task_definition" "app" {
  task_role_arn            = aws_iam_role.task.arn
  family                   = "local-service"
  network_mode             = "bridge"
  requires_compatibilities = ["EC2"]
  cpu                      = "256"
  memory                   = "128"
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
  name                               = "app"
  cluster                            = aws_ecs_cluster.app.arn
  task_definition                    = aws_ecs_task_definition.app.arn
  desired_count                      = var.desired_count
  launch_type                        = "EC2"
  propagate_tags                     = "SERVICE"
  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 100
  wait_for_steady_state              = true
  availability_zone_rebalancing      = "DISABLED"
  tags                               = { Environment = var.environment }
  timeouts {
    create = "2m"
    update = "4m"
    delete = "2m"
  }
}
output "cluster_arn" { value = aws_ecs_cluster.app.arn }
output "definition_arn" { value = aws_ecs_task_definition.app.arn }
output "service_arn" { value = aws_ecs_service.app.id }

resource "aws_iam_role_policy" "queue" {
  name = "queue-access"
  role = aws_iam_role.task.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["sqs:GetQueueUrl", "sqs:SendMessage"], Resource = "arn:aws:sqs:us-east-1:000000000000:terraform-role-traffic" }]
  })
}
