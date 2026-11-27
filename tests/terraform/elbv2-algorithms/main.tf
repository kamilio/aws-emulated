terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "endpoint" { type = string }
variable "listener_port" { type = number }
variable "backend_ports" { type = list(number) }
variable "algorithm" { default = "least_outstanding_requests" }
variable "enabled" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2   = var.endpoint
    elbv2 = var.endpoint
    sts   = var.endpoint
  }
}
resource "aws_vpc" "app" { cidr_block = "10.82.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.82.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_lb" "app" {
  name               = "terraform-algorithm"
  internal           = true
  load_balancer_type = "application"
  subnets            = aws_subnet.app[*].id
}
resource "aws_lb_target_group" "app" {
  name                          = "terraform-algorithm-target"
  target_type                   = "ip"
  vpc_id                        = aws_vpc.app.id
  protocol                      = "HTTP"
  port                          = var.backend_ports[0]
  deregistration_delay          = 0
  load_balancing_algorithm_type = var.algorithm
  health_check {
    path                = "/health"
    interval            = 5
    timeout             = 2
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
  stickiness {
    enabled         = var.enabled
    type            = "lb_cookie"
    cookie_duration = 120
  }
}
resource "aws_lb_target_group_attachment" "app" {
  count            = 2
  target_group_arn = aws_lb_target_group.app.arn
  target_id        = "127.0.0.1"
  port             = var.backend_ports[count.index]
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.listener_port
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
output "endpoint" { value = "http://${aws_lb.app.dns_name}:${var.listener_port}" }
output "balancer" { value = aws_lb.app.arn }
output "group" { value = aws_lb_target_group.app.arn }
output "listener" { value = aws_lb_listener.app.arn }
