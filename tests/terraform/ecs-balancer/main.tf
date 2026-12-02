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
variable "network_balancer" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    apigatewayv2   = lookup(var.service_endpoints, "apigatewayv2", var.endpoint)
    elbv2          = lookup(var.service_endpoints, "elasticloadbalancing", var.endpoint)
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
    stopTimeout      = 2
    workingDirectory = "/scratch"
    mountPoints      = [{ sourceVolume = "scratch", containerPath = "/scratch", readOnly = false }]
    name             = "app"
    image            = "public.ecr.aws/lambda/python:3.11"
    essential        = true
    memory           = 64
    entryPoint       = ["python3", "-u", "-c"]
    command          = ["import http.server,os;open('/scratch/index.html','w').write(os.environ['ENVIRONMENT']);print(os.environ['ENVIRONMENT'],flush=True);http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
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
    assign_public_ip = false
  }
  depends_on = [aws_lb_listener.app]
  load_balancer {
    target_group_arn = aws_lb_target_group.app.arn
    container_name   = "app"
    container_port   = 8080
  }
  propagate_tags                     = "SERVICE"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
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

resource "aws_vpc" "app" { cidr_block = "10.242.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.242.1.0/24"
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

resource "aws_subnet" "balancer" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.242.2.0/24"
  availability_zone = "us-east-1b"
}
resource "aws_lb" "app" {
  name               = "local-ecs-balancer"
  internal           = true
  load_balancer_type = var.network_balancer ? "network" : "application"
  subnets            = [aws_subnet.app.id, aws_subnet.balancer.id]
}
resource "aws_lb_target_group" "app" {
  name                 = "local-ecs-targets"
  port                 = 80
  protocol             = var.network_balancer ? "TCP" : "HTTP"
  target_type          = "ip"
  vpc_id               = aws_vpc.app.id
  deregistration_delay = 2
  health_check {
    protocol            = "HTTP"
    path                = "/"
    interval            = 5
    timeout             = 4
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = 8081
  protocol          = var.network_balancer ? "TCP" : "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
output "url" { value = "http://${aws_lb.app.dns_name}:${aws_lb_listener.app.port}" }
output "target_group_arn" { value = aws_lb_target_group.app.arn }

resource "aws_apigatewayv2_vpc_link" "app" {
  name               = "local-${var.environment}"
  subnet_ids         = [aws_subnet.app.id, aws_subnet.balancer.id]
  security_group_ids = [aws_security_group.app.id]
  tags               = { Environment = var.environment }
}
resource "aws_apigatewayv2_api" "app" {
  name          = "local-private-api"
  protocol_type = "HTTP"
}
resource "aws_apigatewayv2_integration" "app" {
  api_id                 = aws_apigatewayv2_api.app.id
  integration_type       = "HTTP_PROXY"
  integration_method     = "ANY"
  integration_uri        = aws_lb_listener.app.arn
  connection_type        = "VPC_LINK"
  connection_id          = aws_apigatewayv2_vpc_link.app.id
  payload_format_version = "1.0"
  request_parameters     = { "overwrite:path" = "$request.path" }
}
resource "aws_apigatewayv2_route" "app" {
  api_id    = aws_apigatewayv2_api.app.id
  route_key = "$default"
  target    = "integrations/${aws_apigatewayv2_integration.app.id}"
}
resource "aws_apigatewayv2_stage" "app" {
  api_id      = aws_apigatewayv2_api.app.id
  name        = "local"
  auto_deploy = true
}
output "gateway_url" { value = "${aws_apigatewayv2_api.app.api_endpoint}/${aws_apigatewayv2_stage.app.name}/" }
output "api_id" { value = aws_apigatewayv2_api.app.id }
output "integration_id" { value = aws_apigatewayv2_integration.app.id }
output "vpc_link_id" { value = aws_apigatewayv2_vpc_link.app.id }
