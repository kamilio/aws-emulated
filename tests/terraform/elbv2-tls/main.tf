terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "listener_port" { default = 8443 }
variable "revision" { default = "one" }
variable "ssl_policy" { default = "ELBSecurityPolicy-TLS13-1-2-Res-2021-06" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    acm   = lookup(var.service_endpoints, "acm", var.endpoint)
    ec2   = lookup(var.service_endpoints, "ec2", var.endpoint)
    elbv2 = lookup(var.service_endpoints, "elbv2", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_acm_certificate" "app" {
  for_each          = toset(["app", "secure"])
  private_key       = file("${path.module}/${each.key}-key.pem")
  certificate_body  = file("${path.module}/${each.key}-cert.pem")
  certificate_chain = file("${path.module}/chain.pem")
  tags              = { Revision = var.revision }
}
resource "aws_vpc" "app" { cidr_block = "10.84.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.84.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_lb" "app" {
  name               = "terraform-tls"
  internal           = true
  load_balancer_type = "application"
  subnets            = aws_subnet.app[*].id
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.listener_port
  protocol          = "HTTPS"
  ssl_policy        = var.ssl_policy
  certificate_arn   = aws_acm_certificate.app["app"].arn
  default_action {
    type = "fixed-response"
    fixed_response {
      content_type = "text/plain"
      status_code  = "200"
      message_body = "Terraform TLS ${var.revision}"
    }
  }
  tags = { Revision = var.revision }
}
resource "aws_lb_listener_certificate" "secure" {
  listener_arn    = aws_lb_listener.app.arn
  certificate_arn = aws_acm_certificate.app["secure"].arn
}
output "address" { value = aws_lb.app.dns_name }
output "listener" { value = aws_lb_listener.app.arn }
output "certificates" { value = { for k, v in aws_acm_certificate.app : k => v.arn } }
