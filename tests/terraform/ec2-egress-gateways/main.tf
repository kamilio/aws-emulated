terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "target_index" { default = 0 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  default_tags { tags = { Project = "local-ipv6" } }
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
}
resource "aws_vpc" "app" {
  cidr_block                       = "10.97.0.0/16"
  assign_generated_ipv6_cidr_block = true
}
resource "aws_egress_only_internet_gateway" "app" {
  count  = 2
  vpc_id = aws_vpc.app.id
  tags   = { Name = "app-${count.index}", Environment = var.environment }
}
resource "aws_route_table" "app" { vpc_id = aws_vpc.app.id }
resource "aws_route" "egress" {
  route_table_id              = aws_route_table.app.id
  destination_ipv6_cidr_block = "::/0"
  egress_only_gateway_id      = aws_egress_only_internet_gateway.app[var.target_index].id
}
output "gateways" { value = aws_egress_only_internet_gateway.app[*].id }
output "vpc" { value = aws_vpc.app.id }
output "table" { value = aws_route_table.app.id }
