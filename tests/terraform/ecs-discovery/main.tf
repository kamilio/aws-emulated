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
    apigatewayv2     = lookup(var.service_endpoints, "apigatewayv2", var.endpoint)
    ec2              = lookup(var.service_endpoints, "ec2", var.endpoint)
    ecs              = lookup(var.service_endpoints, "ecs", var.endpoint)
    sts              = lookup(var.service_endpoints, "sts", var.endpoint)
    servicediscovery = lookup(var.service_endpoints, "servicediscovery", var.endpoint)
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
output "vpc" { value = aws_vpc.app.id }
output "registry" { value = aws_service_discovery_service.app.id }
output "service" { value = aws_ecs_service.app.id }

resource "aws_apigatewayv2_api" "app" {
  name          = "local-discovery"
  protocol_type = "HTTP"
}
resource "aws_apigatewayv2_vpc_link" "app" {
  name               = "local-discovery"
  subnet_ids         = aws_subnet.app[*].id
  security_group_ids = [aws_vpc.app.default_security_group_id]
}
resource "aws_apigatewayv2_integration" "app" {
  api_id             = aws_apigatewayv2_api.app.id
  integration_type   = "HTTP_PROXY"
  integration_method = "ANY"
  integration_uri    = "${aws_service_discovery_service.app.arn}?ECS_SERVICE_NAME=app"
  connection_type    = "VPC_LINK"
  connection_id      = aws_apigatewayv2_vpc_link.app.id
}
resource "aws_apigatewayv2_route" "app" {
  api_id    = aws_apigatewayv2_api.app.id
  route_key = "$default"
  target    = "integrations/${aws_apigatewayv2_integration.app.id}"
}
resource "aws_apigatewayv2_stage" "app" {
  api_id      = aws_apigatewayv2_api.app.id
  name        = "$default"
  auto_deploy = true
}
output "gateway" { value = aws_apigatewayv2_api.app.api_endpoint }
output "api_id" { value = aws_apigatewayv2_api.app.id }
output "integration" { value = aws_apigatewayv2_integration.app.id }
output "vpc_link" { value = aws_apigatewayv2_vpc_link.app.id }
