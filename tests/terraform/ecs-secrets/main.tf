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
    ecs            = lookup(var.service_endpoints, "ecs", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
    cloudwatchlogs = lookup(var.service_endpoints, "logs", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
    ssm            = lookup(var.service_endpoints, "ssm", var.endpoint)
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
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
  depends_on               = [aws_secretsmanager_secret_version.app]
  container_definitions = jsonencode([{
    name       = "app"
    image      = "public.ecr.aws/lambda/python:3.11"
    essential  = true
    memory     = 64
    entryPoint = ["python3", "-u", "-c"]
    command    = ["import http.server,os;print(os.environ['ENVIRONMENT'],flush=True);http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.app.name
        awslogs-region        = "us-east-1"
        awslogs-stream-prefix = "service"
      }
    }
    secrets = [
      { name = "DB_PASSWORD", valueFrom = "${aws_secretsmanager_secret.app.arn}:password::" },
      { name = "CONFIG_VALUE", valueFrom = aws_ssm_parameter.app.arn }
    ]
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

resource "aws_kms_key" "app" {
  description             = "ECS development secrets"
  deletion_window_in_days = 7
}
resource "aws_secretsmanager_secret" "app" {
  name                    = "ecs/application"
  kms_key_id              = aws_kms_key.app.arn
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "app" {
  secret_id     = aws_secretsmanager_secret.app.id
  secret_string = jsonencode({ password = "${var.environment}-secret" })
}
resource "aws_ssm_parameter" "app" {
  name   = "/ecs/configuration"
  type   = "SecureString"
  value  = "${var.environment}-parameter"
  key_id = aws_kms_key.app.arn
}
