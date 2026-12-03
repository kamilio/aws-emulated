terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "listener_port" { type = number }
variable "backend_ports" { type = list(number) }
variable "blue_weight" { default = 1 }
variable "green_weight" { default = 0 }
variable "sticky" { default = true }
variable "duration" { default = 120 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam   = lookup(var.service_endpoints, "iam", var.endpoint)
    ec2   = lookup(var.service_endpoints, "ec2", var.endpoint)
    elbv2 = var.endpoint
    sts   = lookup(var.service_endpoints, "sts", var.endpoint)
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
  name               = "terraform-weighted"
  internal           = true
  load_balancer_type = "application"
  subnets            = aws_subnet.app[*].id
}
resource "aws_lb_target_group" "app" {
  count                = 2
  name                 = "weighted-${count.index == 0 ? "blue" : "green"}"
  target_type          = "ip"
  vpc_id               = aws_vpc.app.id
  protocol             = "HTTP"
  port                 = var.backend_ports[count.index]
  deregistration_delay = 0
  health_check {
    path                = "/health"
    interval            = 5
    timeout             = 2
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}
resource "aws_lb_target_group_attachment" "app" {
  count            = 2
  target_group_arn = aws_lb_target_group.app[count.index].arn
  target_id        = "127.0.0.1"
  port             = var.backend_ports[count.index]
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.listener_port
  protocol          = "HTTP"
  default_action {
    type = "forward"
    forward {
      target_group {
        arn    = aws_lb_target_group.app[0].arn
        weight = var.blue_weight
      }
      target_group {
        arn    = aws_lb_target_group.app[1].arn
        weight = var.green_weight
      }
      stickiness {
        enabled  = var.sticky
        duration = var.duration
      }
    }
  }
}
resource "aws_lb_listener_rule" "green" {
  listener_arn = aws_lb_listener.app.arn
  priority     = 10
  condition {
    path_pattern { values = ["/green"] }
  }
  action {
    type = "forward"
    forward {
      target_group {
        arn    = aws_lb_target_group.app[0].arn
        weight = 0
      }
      target_group {
        arn    = aws_lb_target_group.app[1].arn
        weight = 1
      }
      stickiness {
        enabled  = var.sticky
        duration = var.duration
      }
    }
  }
}
output "endpoint" { value = "http://${aws_lb.app.dns_name}:${var.listener_port}" }
output "balancer" { value = aws_lb.app.arn }
output "groups" { value = aws_lb_target_group.app[*].arn }
output "listener" { value = aws_lb_listener.app.arn }
output "rule" { value = aws_lb_listener_rule.green.arn }

data "aws_iam_role" "service" {
  count      = contains(keys(var.service_endpoints), "iam") ? 1 : 0
  name       = "AWSServiceRoleForElasticLoadBalancing"
  depends_on = [aws_lb.app]
}
output "service_role_arn" { value = try(data.aws_iam_role.service[0].arn, null) }
