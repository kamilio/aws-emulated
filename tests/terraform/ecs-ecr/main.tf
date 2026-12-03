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
variable "repository" { type = string }
variable "digest" { type = string }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ecr = lookup(var.service_endpoints, "ecr", var.endpoint)
    ecs = lookup(var.service_endpoints, "ecs", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
data "aws_ecr_repository" "app" { name = var.repository }
resource "aws_ecs_cluster" "app" { name = "terraform-images" }
resource "aws_ecs_task_definition" "app" {
  family                   = "terraform-images"
  network_mode             = "bridge"
  requires_compatibilities = ["EC2"]
  container_definitions = jsonencode([{
    name        = "web"
    image       = "${data.aws_ecr_repository.app.repository_url}@${var.digest}"
    memory      = 64
    stopTimeout = 1
    healthCheck = {
      command  = ["CMD-SHELL", "printf 'GET / HTTP/1.1\\r\\nHost: localhost\\r\\n\\r\\n' | socat - TCP:127.0.0.1:8080 | grep build-"]
      interval = 5
      timeout  = 2
      retries  = 2
    }
  }])
}
resource "aws_ecs_service" "app" {
  name                               = "app"
  cluster                            = aws_ecs_cluster.app.arn
  task_definition                    = aws_ecs_task_definition.app.arn
  desired_count                      = 2
  launch_type                        = "EC2"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  wait_for_steady_state              = true
  availability_zone_rebalancing      = "DISABLED"
  timeouts {
    create = "2m"
    update = "2m"
    delete = "2m"
  }
}
