terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "address" { default = "127.0.0.1" }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2     = lookup(var.service_endpoints, "ec2", var.endpoint)
    route53 = lookup(var.service_endpoints, "route53", var.endpoint)
    sts     = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_vpc" "app" {
  cidr_block           = "10.98.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
}
resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.98.1.0/24"
  map_public_ip_on_launch = true
}
resource "aws_security_group" "app" {
  name   = "dns-guest"
  vpc_id = aws_vpc.app.id
}
resource "aws_vpc_security_group_ingress_rule" "app" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}
resource "aws_route53_zone" "app" {
  name = "production.internal"
  vpc { vpc_id = aws_vpc.app.id }
}
resource "aws_route53_record" "app" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "api.production.internal"
  type    = "A"
  ttl     = 0
  records = [var.address]
}
resource "aws_route53_record" "alias" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "app.production.internal"
  type    = "CNAME"
  ttl     = 0
  records = [aws_route53_record.app.fqdn]
}
resource "aws_instance" "app" {
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.app.id
  vpc_security_group_ids = [aws_security_group.app.id]
  user_data              = file("${path.module}/user-data.sh")
  metadata_options { http_endpoint = "disabled" }
  depends_on = [aws_vpc_security_group_ingress_rule.app, aws_route53_record.alias]
}
output "instance_id" { value = aws_instance.app.id }
output "volume_id" { value = aws_instance.app.root_block_device[0].volume_id }
output "zone_id" { value = aws_route53_zone.app.zone_id }
