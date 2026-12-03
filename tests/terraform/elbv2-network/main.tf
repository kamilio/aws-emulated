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
variable "listener_port" { type = number }
variable "tls_port" { type = number }
variable "backend_port" { type = number }
variable "revision" { default = "one" }
variable "alpn" { default = "HTTP2Preferred" }
variable "idle_timeout" { default = 350 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    acm   = lookup(var.service_endpoints, "acm", var.endpoint)
    iam   = lookup(var.service_endpoints, "iam", var.endpoint)
    ec2   = lookup(var.service_endpoints, "ec2", var.endpoint)
    elbv2 = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_acm_certificate" "app" {
  private_key       = file("${path.module}/key.pem")
  certificate_body  = file("${path.module}/cert.pem")
  certificate_chain = file("${path.module}/chain.pem")
  tags              = { Revision = var.revision }
}
resource "aws_vpc" "app" { cidr_block = "10.85.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.85.0.0/24"
  availability_zone = "us-east-1a"
}
resource "aws_lb" "app" {
  name                             = "terraform-network"
  internal                         = true
  load_balancer_type               = "network"
  subnets                          = [aws_subnet.app.id]
  enable_cross_zone_load_balancing = true
  tags                             = { Revision = var.revision }
}
resource "aws_lb_target_group" "app" {
  name                   = "terraform-network"
  port                   = var.backend_port
  protocol               = "TCP"
  target_type            = "ip"
  vpc_id                 = aws_vpc.app.id
  deregistration_delay   = 1
  connection_termination = true
  health_check {
    protocol            = "TCP"
    interval            = 5
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
  tags = { Revision = var.revision }
}
resource "aws_lb_target_group_attachment" "app" {
  target_group_arn = aws_lb_target_group.app.arn
  target_id        = "127.0.0.1"
  port             = var.backend_port
}
resource "aws_lb_listener" "tcp" {
  load_balancer_arn        = aws_lb.app.arn
  port                     = var.listener_port
  protocol                 = "TCP"
  tcp_idle_timeout_seconds = var.idle_timeout
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
resource "aws_lb_listener" "tls" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.tls_port
  protocol          = "TLS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-Res-2021-06"
  certificate_arn   = aws_acm_certificate.app.arn
  alpn_policy       = var.alpn
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
output "address" { value = aws_lb.app.dns_name }
output "lb" { value = aws_lb.app.arn }
output "group" { value = aws_lb_target_group.app.arn }
output "tcp" { value = aws_lb_listener.tcp.arn }
output "tls" { value = aws_lb_listener.tls.arn }

data "aws_iam_role" "service" {
  count      = contains(keys(var.service_endpoints), "iam") ? 1 : 0
  name       = "AWSServiceRoleForElasticLoadBalancing"
  depends_on = [aws_lb.app]
}
output "service_role_arn" { value = try(data.aws_iam_role.service[0].arn, null) }
