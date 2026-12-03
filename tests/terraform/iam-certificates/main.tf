terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "listener_port" { default = 8443 }
variable "revision" { default = "one" }
variable "certificate_revision" { default = "one" }
variable "ssl_policy" { default = "ELBSecurityPolicy-TLS13-1-2-Res-2021-06" }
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
    elbv2 = lookup(var.service_endpoints, "elbv2", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_iam_server_certificate" "app" {
  for_each          = toset(["app", "secure"])
  name              = "${each.key}-${var.certificate_revision}"
  path              = "/${var.certificate_revision}/"
  private_key       = file("${path.module}/${each.key}-key.pem")
  certificate_body  = file("${path.module}/${each.key}-cert.pem")
  certificate_chain = file("${path.module}/chain.pem")
  tags              = { Revision = var.revision }
  # IAM never returns private keys, including during Terraform import.
  lifecycle { ignore_changes = [private_key] }
}
resource "aws_vpc" "app" { cidr_block = "10.84.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.84.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_lb" "app" {
  name               = "terraform-iam-tls"
  internal           = true
  load_balancer_type = "application"
  subnets            = aws_subnet.app[*].id
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.listener_port
  protocol          = "HTTPS"
  ssl_policy        = var.ssl_policy
  certificate_arn   = aws_iam_server_certificate.app["app"].arn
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
  certificate_arn = aws_iam_server_certificate.app["secure"].arn
}
output "address" { value = aws_lb.app.dns_name }
output "listener" { value = aws_lb_listener.app.arn }
output "certificates" { value = { for k, v in aws_iam_server_certificate.app : k => v.arn } }

data "aws_iam_server_certificate" "selected" {
  name = aws_iam_server_certificate.app["app"].name
}
output "selected" { value = data.aws_iam_server_certificate.selected.arn }
output "ids" { value = { for k, v in aws_iam_server_certificate.app : k => v.id } }
