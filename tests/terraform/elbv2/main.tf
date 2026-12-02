terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "listener_port" { default = 8081 }
variable "message" { default = "initial response" }
variable "health_path" { default = "/" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2   = lookup(var.service_endpoints, "ec2", var.endpoint)
    elbv2 = lookup(var.service_endpoints, "elbv2", var.endpoint)
    sts   = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_vpc" "app" { cidr_block = "10.82.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.82.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_instance" "app" {
  ami                         = "ami-00000000000000001"
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app[0].id
  associate_public_ip_address = false
  user_data                   = file("${path.module}/user-data.sh")
  root_block_device {
    volume_size = 8
    volume_type = "gp3"
    encrypted   = false
  }
  metadata_options { http_endpoint = "disabled" }
  tags = { Name = "private-load-balancer-target" }
}
resource "aws_lb" "app" {
  name               = "terraform-local-alb"
  internal           = true
  load_balancer_type = "application"
  subnets            = aws_subnet.app[*].id
  tags               = { Revision = var.message }
}
resource "aws_lb_target_group" "app" {
  name                 = "terraform-local-targets"
  port                 = 8080
  protocol             = "HTTP"
  vpc_id               = aws_vpc.app.id
  deregistration_delay = 0
  health_check {
    path                = var.health_path
    interval            = 5
    timeout             = 2
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
  tags = { Revision = var.message }
}
resource "aws_lb_target_group_attachment" "app" {
  target_group_arn = aws_lb_target_group.app.arn
  target_id        = aws_instance.app.id
  port             = 8080
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.listener_port
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
  tags = { Revision = var.message }
}
resource "aws_lb_listener_rule" "fixed" {
  listener_arn = aws_lb_listener.app.arn
  priority     = 10
  action {
    type = "fixed-response"
    fixed_response {
      content_type = "text/plain"
      message_body = var.message
      status_code  = "200"
    }
  }
  condition {
    path_pattern { values = ["/fixed/*"] }
  }
  tags = { Revision = var.message }
}
output "address" { value = aws_lb.app.dns_name }
output "instance_id" { value = aws_instance.app.id }
output "load_balancer_arn" { value = aws_lb.app.arn }
output "target_group_arn" { value = aws_lb_target_group.app.arn }
output "listener_arn" { value = aws_lb_listener.app.arn }
output "rule_arn" { value = aws_lb_listener_rule.fixed.arn }
