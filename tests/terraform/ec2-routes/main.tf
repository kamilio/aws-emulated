terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "manage_local" { default = false }
variable "restore_local" { default = true }
variable "target_index" { default = 0 }
variable "ipv6" { default = false }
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
resource "aws_vpc" "app" {
  cidr_block                       = "10.97.0.0/16"
  assign_generated_ipv6_cidr_block = var.ipv6
}
resource "aws_subnet" "app" {
  count           = 2
  vpc_id          = aws_vpc.app.id
  cidr_block      = "10.97.${count.index}.0/24"
  ipv6_cidr_block = var.ipv6 ? cidrsubnet(aws_vpc.app.ipv6_cidr_block, 8, count.index) : null
}
resource "aws_network_interface" "appliance" {
  count             = 2
  subnet_id         = aws_subnet.app[0].id
  source_dest_check = false
}
resource "aws_route_table" "app" { vpc_id = aws_vpc.app.id }
resource "aws_route_table_association" "app" {
  subnet_id      = aws_subnet.app[0].id
  route_table_id = aws_route_table.app.id
}
resource "aws_route" "local" {
  count                       = var.manage_local ? 1 : 0
  route_table_id              = aws_route_table.app.id
  destination_cidr_block      = var.ipv6 ? null : aws_vpc.app.cidr_block
  destination_ipv6_cidr_block = var.ipv6 ? aws_vpc.app.ipv6_cidr_block : null
  gateway_id                  = var.restore_local ? "local" : null
  network_interface_id        = var.restore_local ? null : aws_network_interface.appliance[var.target_index].id
}
resource "aws_route" "subnet" {
  route_table_id              = aws_route_table.app.id
  destination_cidr_block      = var.ipv6 ? null : aws_subnet.app[1].cidr_block
  destination_ipv6_cidr_block = var.ipv6 ? aws_subnet.app[1].ipv6_cidr_block : null
  network_interface_id        = aws_network_interface.appliance[var.target_index].id
}
output "table" { value = aws_route_table.app.id }
output "interfaces" { value = aws_network_interface.appliance[*].id }
output "vpc" { value = aws_vpc.app.id }
output "ids" {
  value = {
    local  = aws_route.local[*].id
    subnet = aws_route.subnet.id
  }
}

output "cidrs" {
  value = {
    local  = var.ipv6 ? aws_vpc.app.ipv6_cidr_block : aws_vpc.app.cidr_block
    subnet = var.ipv6 ? aws_subnet.app[1].ipv6_cidr_block : aws_subnet.app[1].cidr_block
  }
}
