terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "name" { default = "prefix-networks" }
variable "description" { default = "original" }
variable "maximum" { default = 2 }
variable "cidrs" { default = ["192.0.2.0/24"] }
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
  default_tags { tags = { Project = "prefix-lists" } }
}
resource "aws_ec2_managed_prefix_list" "networks" {
  name           = var.name
  address_family = "IPv4"
  max_entries    = var.maximum
  dynamic "entry" {
    for_each = toset(var.cidrs)
    content {
      cidr        = entry.value
      description = var.description
    }
  }
  tags = { Name = var.name }
}
resource "aws_ec2_managed_prefix_list" "ipv6" {
  name           = "ipv6-networks"
  address_family = "IPv6"
  max_entries    = 2
}
resource "aws_ec2_managed_prefix_list_entry" "ipv6" {
  prefix_list_id = aws_ec2_managed_prefix_list.ipv6.id
  cidr           = "2001:db8::/64"
  description    = var.description
}
data "aws_ec2_managed_prefix_list" "networks" {
  id = aws_ec2_managed_prefix_list.networks.id
}
data "aws_ec2_managed_prefix_list" "s3" {
  name = "com.amazonaws.us-east-1.s3"
}
resource "aws_vpc" "app" { cidr_block = "10.85.0.0/16" }
resource "aws_internet_gateway" "app" { vpc_id = aws_vpc.app.id }
resource "aws_route_table" "app" { vpc_id = aws_vpc.app.id }
resource "aws_route" "networks" {
  route_table_id             = aws_route_table.app.id
  destination_prefix_list_id = aws_ec2_managed_prefix_list.networks.id
  gateway_id                 = aws_internet_gateway.app.id
}
resource "aws_security_group" "app" {
  name   = "prefix-list-rules"
  vpc_id = aws_vpc.app.id
}
resource "aws_vpc_security_group_egress_rule" "networks" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  prefix_list_id    = aws_ec2_managed_prefix_list.networks.id
}
output "ids" {
  value = {
    "aws_ec2_managed_prefix_list.networks"        = aws_ec2_managed_prefix_list.networks.id
    "aws_ec2_managed_prefix_list.ipv6"            = aws_ec2_managed_prefix_list.ipv6.id
    "aws_ec2_managed_prefix_list_entry.ipv6"      = aws_ec2_managed_prefix_list_entry.ipv6.id
    "aws_vpc_security_group_egress_rule.networks" = aws_vpc_security_group_egress_rule.networks.id
  }
}
output "entries" { value = data.aws_ec2_managed_prefix_list.networks.entries }
output "aws_owner" { value = data.aws_ec2_managed_prefix_list.s3.owner_id }
output "route" { value = aws_route.networks.id }
