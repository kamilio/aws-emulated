terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "protocol" { default = "6" }
variable "cidr" { default = "10.98.1.0/24" }
variable "description" { default = "initial" }
locals { ports = contains(["6", "17"], var.protocol) }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
}
resource "aws_vpc" "app" { cidr_block = "10.98.0.0/16" }
resource "aws_security_group" "modern" {
  name   = "modern-rules"
  vpc_id = aws_vpc.app.id
}
resource "aws_security_group" "legacy" {
  name   = "inline-rules"
  vpc_id = aws_vpc.app.id
  ingress {
    protocol    = var.protocol
    from_port   = local.ports ? 443 : 0
    to_port     = local.ports ? 443 : 0
    cidr_blocks = [var.cidr]
    description = var.description
  }
}
resource "aws_vpc_security_group_ingress_rule" "ipv4" {
  security_group_id = aws_security_group.modern.id
  ip_protocol       = var.protocol
  from_port         = local.ports ? 443 : null
  to_port           = local.ports ? 443 : null
  cidr_ipv4         = var.cidr
  description       = var.description
}
resource "aws_vpc_security_group_ingress_rule" "ipv6" {
  security_group_id = aws_security_group.modern.id
  ip_protocol       = "icmpv6"
  from_port         = -1
  to_port           = -1
  cidr_ipv6         = "2001:db8:98::/64"
}
resource "aws_vpc_security_group_ingress_rule" "reference" {
  security_group_id            = aws_security_group.modern.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
  referenced_security_group_id = aws_vpc.app.default_security_group_id
  description                  = var.description
}
data "aws_prefix_list" "s3" { name = "com.amazonaws.us-east-1.s3" }
resource "aws_vpc_security_group_egress_rule" "prefix" {
  security_group_id = aws_security_group.modern.id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  prefix_list_id    = data.aws_prefix_list.s3.id
}
resource "aws_security_group_rule" "legacy_in" {
  type              = "ingress"
  security_group_id = aws_security_group.modern.id
  protocol          = "tcp"
  from_port         = 8443
  to_port           = 8443
  cidr_blocks       = ["10.98.3.0/24", "10.98.4.0/24"]
  description       = var.description
}
resource "aws_security_group_rule" "legacy_out" {
  type              = "egress"
  security_group_id = aws_security_group.modern.id
  protocol          = "tcp"
  from_port         = 9443
  to_port           = 9443
  prefix_list_ids   = [data.aws_prefix_list.s3.id]
  description       = var.description
}
output "legacy_imports" {
  value = {
    "aws_security_group_rule.legacy_in"  = "${aws_security_group.modern.id}_ingress_tcp_8443_8443_10.98.3.0/24_10.98.4.0/24"
    "aws_security_group_rule.legacy_out" = "${aws_security_group.modern.id}_egress_tcp_9443_9443_${data.aws_prefix_list.s3.id}"
  }
}
output "modern_group" { value = aws_security_group.modern.id }
output "ids" {
  value = {
    "aws_security_group_rule.legacy_in"             = aws_security_group_rule.legacy_in.id
    "aws_security_group_rule.legacy_out"            = aws_security_group_rule.legacy_out.id
    "aws_security_group.legacy"                     = aws_security_group.legacy.id
    "aws_vpc_security_group_ingress_rule.ipv4"      = aws_vpc_security_group_ingress_rule.ipv4.id
    "aws_vpc_security_group_ingress_rule.ipv6"      = aws_vpc_security_group_ingress_rule.ipv6.id
    "aws_vpc_security_group_ingress_rule.reference" = aws_vpc_security_group_ingress_rule.reference.id
    "aws_vpc_security_group_egress_rule.prefix"     = aws_vpc_security_group_egress_rule.prefix.id
  }
}
