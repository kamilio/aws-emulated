terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "service_endpoints" { type = map(string) }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "local"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2             = var.service_endpoints.ec2
    route53resolver = var.service_endpoints.route53resolver
  }
  default_tags { tags = { Environment = var.environment } }
}
resource "aws_vpc" "app" { cidr_block = "10.87.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.87.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_security_group" "dns" {
  name   = "resolver-terraform"
  vpc_id = aws_vpc.app.id
  egress {
    from_port   = 53
    to_port     = 53
    protocol    = "udp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "aws_route53_resolver_endpoint" "outbound" {
  name               = "resolver-${var.environment}"
  direction          = "OUTBOUND"
  security_group_ids = [aws_security_group.dns.id]
  dynamic "ip_address" {
    for_each = aws_subnet.app
    content { subnet_id = ip_address.value.id }
  }
}
resource "aws_route53_resolver_rule" "forward" {
  domain_name          = "corp.internal"
  name                 = "forward-${var.environment}"
  rule_type            = "FORWARD"
  resolver_endpoint_id = aws_route53_resolver_endpoint.outbound.id
  target_ip {
    ip   = "127.0.0.1"
    port = 1053
  }
}
resource "aws_route53_resolver_rule_association" "app" {
  resolver_rule_id = aws_route53_resolver_rule.forward.id
  vpc_id           = aws_vpc.app.id
  name             = "application"
}
resource "aws_route53_resolver_dnssec_config" "app" { resource_id = aws_vpc.app.id }
resource "aws_route53_resolver_firewall_domain_list" "app" {
  name    = "domains-${var.environment}"
  domains = ["*.${var.environment}.example.com", "blocked.example.com"]
}
output "ids" {
  value = {
    "aws_route53_resolver_endpoint.outbound"        = aws_route53_resolver_endpoint.outbound.id
    "aws_route53_resolver_rule.forward"             = aws_route53_resolver_rule.forward.id
    "aws_route53_resolver_rule_association.app"     = aws_route53_resolver_rule_association.app.id
    "aws_route53_resolver_dnssec_config.app"        = aws_route53_resolver_dnssec_config.app.id
    "aws_route53_resolver_firewall_domain_list.app" = aws_route53_resolver_firewall_domain_list.app.id
  }
}
