terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "backend_port" { type = number }
variable "tls_port" { type = number }
variable "plain_port" { type = number }
variable "network_balancer" { default = false }
variable "domain" { default = "private.example.com" }
variable "tls_enabled" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    acm          = lookup(var.service_endpoints, "acm", var.endpoint)
    ec2          = lookup(var.service_endpoints, "ec2", var.endpoint)
    elbv2        = lookup(var.service_endpoints, "elbv2", var.endpoint)
    apigatewayv2 = lookup(var.service_endpoints, "apigatewayv2", var.endpoint)
  }
}
resource "aws_vpc" "app" { cidr_block = "10.86.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.86.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_acm_certificate" "app" {
  domain_name       = var.domain
  validation_method = "DNS"
  key_algorithm     = "EC_prime256v1"
  lifecycle { create_before_destroy = true }
}
resource "aws_lb" "app" {
  name               = "private-tls"
  internal           = true
  load_balancer_type = var.network_balancer ? "network" : "application"
  subnets            = aws_subnet.app[*].id
}
resource "aws_lb_target_group" "app" {
  name                 = "private-tls"
  port                 = var.backend_port
  protocol             = var.network_balancer ? "TCP" : "HTTP"
  target_type          = "ip"
  vpc_id               = aws_vpc.app.id
  deregistration_delay = 1
  health_check {
    protocol = "HTTP"
    path     = "/health"
    interval = 5
  }
}
resource "aws_lb_target_group_attachment" "app" {
  target_group_arn = aws_lb_target_group.app.arn
  target_id        = "127.0.0.1"
}
resource "aws_lb_listener" "tls" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.tls_port
  protocol          = var.network_balancer ? "TLS" : "HTTPS"
  certificate_arn   = aws_acm_certificate.app.arn
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-Res-2021-06"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
resource "aws_lb_listener" "plain" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.plain_port
  protocol          = var.network_balancer ? "TCP" : "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
resource "aws_security_group" "link" {
  name   = "private-tls-link"
  vpc_id = aws_vpc.app.id
}
resource "aws_apigatewayv2_vpc_link" "app" {
  name               = "private-tls"
  subnet_ids         = aws_subnet.app[*].id
  security_group_ids = [aws_security_group.link.id]
}
resource "aws_apigatewayv2_api" "app" {
  name          = "private-tls"
  protocol_type = "HTTP"
}
resource "aws_apigatewayv2_integration" "app" {
  api_id                 = aws_apigatewayv2_api.app.id
  integration_type       = "HTTP_PROXY"
  integration_method     = "ANY"
  integration_uri        = var.tls_enabled ? aws_lb_listener.tls.arn : aws_lb_listener.plain.arn
  connection_type        = "VPC_LINK"
  connection_id          = aws_apigatewayv2_vpc_link.app.id
  payload_format_version = "1.0"
  dynamic "tls_config" {
    for_each = var.tls_enabled ? [var.domain] : []
    content { server_name_to_verify = tls_config.value }
  }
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
output "api" { value = aws_apigatewayv2_api.app.id }
output "endpoint" { value = aws_apigatewayv2_api.app.api_endpoint }
output "integration" { value = aws_apigatewayv2_integration.app.id }
output "link" { value = aws_apigatewayv2_vpc_link.app.id }
