terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "ipv6" { default = false }
variable "addresses" { default = 1 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}
resource "aws_vpc" "app" {
  cidr_block                       = "10.94.0.0/16"
  assign_generated_ipv6_cidr_block = var.ipv6
  tags                             = { Name = "ipv6-development" }
}
resource "aws_subnet" "app" {
  vpc_id                          = aws_vpc.app.id
  cidr_block                      = "10.94.1.0/24"
  ipv6_cidr_block                 = var.ipv6 ? cidrsubnet(aws_vpc.app.ipv6_cidr_block, 8, 1) : null
  assign_ipv6_address_on_creation = var.ipv6
}
resource "aws_network_interface" "app" {
  subnet_id          = aws_subnet.app.id
  ipv6_address_count = var.ipv6 ? var.addresses : 0
  tags               = { Name = "ipv6-interface" }
}
output "vpc" { value = aws_vpc.app.id }
output "subnet" { value = aws_subnet.app.id }
output "interface" { value = aws_network_interface.app.id }
output "addresses" { value = aws_network_interface.app.ipv6_addresses }
