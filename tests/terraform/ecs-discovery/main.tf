terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "desired_count" { default = 1 }
variable "port" {
  type    = number
  default = 8080
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2              = var.endpoint
    ecs              = var.endpoint
    sts              = var.endpoint
    servicediscovery = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "app" { cidr_block = "10.237.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.237.${count.index + 1}.0/24"
  availability_zone = ["us-east-1a", "us-east-1b"][count.index]
}
resource "aws_service_discovery_private_dns_namespace" "app" {
  name = "terraform.internal"
  vpc  = aws_vpc.app.id
}
resource "aws_service_discovery_service" "app" {
  name = "app"
  dns_config {
    namespace_id   = aws_service_discovery_private_dns_namespace.app.id
    routing_policy = "MULTIVALUE"
    dns_records {
      type = "SRV"
      ttl  = 5
    }
  }
  health_check_custom_config { failure_threshold = 1 }
  tags = { Environment = var.environment }
}
resource "aws_ecs_cluster" "app" { name = "local-discovery" }
resource "aws_ecs_task_definition" "app" {
  family                   = "local-discovery"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  container_definitions = jsonencode([{
    name        = "app"
    image       = "public.ecr.aws/lambda/python:3.11"
    essential   = true
    memory      = 64
    stopTimeout = 2
    entryPoint  = ["python3", "-u", "-c"]
    command     = ["import http.server,os;http.server.HTTPServer(('0.0.0.0',int(os.environ['PORT'])),http.server.SimpleHTTPRequestHandler).serve_forever()"]
    healthCheck = {
      command  = ["CMD", "python3", "-c", "import urllib.request;urllib.request.urlopen('http://127.0.0.1:${var.port}')"]
      interval = 5
      timeout  = 10
      retries  = 1
    }
    environment  = [{ name = "ENVIRONMENT", value = var.environment }, { name = "PORT", value = tostring(var.port) }]
    portMappings = [{ containerPort = var.port, protocol = "tcp" }]
  }])
}
resource "aws_ecs_service" "app" {
  name            = "app"
  cluster         = aws_ecs_cluster.app.arn
  task_definition = aws_ecs_task_definition.app.arn
  desired_count   = var.desired_count
  launch_type     = "FARGATE"
  network_configuration { subnets = aws_subnet.app[*].id }
  service_registries {
    registry_arn = aws_service_discovery_service.app.arn
    port         = var.port
  }
  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 200
  wait_for_steady_state              = true
  availability_zone_rebalancing      = "DISABLED"
  timeouts {
    create = "2m"
    update = "2m"
    delete = "2m"
  }
}
output "registry" { value = aws_service_discovery_service.app.id }
output "service" { value = aws_ecs_service.app.id }
