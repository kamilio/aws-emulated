terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "domain" { default = "development.internal" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_default_vpc_dhcp_options" "ambient" {
  tags = { Name = "ambient", Environment = var.environment }
}
data "aws_vpc_dhcp_options" "ambient" {
  dhcp_options_id = aws_default_vpc_dhcp_options.ambient.id
}
resource "aws_vpc" "app" {
  count      = 2
  cidr_block = "10.${94 + count.index}.0.0/16"
  tags       = { Environment = var.environment }
}
resource "aws_vpc_dhcp_options" "app" {
  domain_name                       = var.domain
  domain_name_servers               = ["AmazonProvidedDNS", "10.94.0.10", "2001:db8::1"]
  ntp_servers                       = ["169.254.169.123", "fd00:ec2::123"]
  netbios_name_servers              = ["10.94.0.11"]
  netbios_node_type                 = "2"
  ipv6_address_preferred_lease_time = "3600"
  tags                              = { Name = "application", Environment = var.environment }
  lifecycle { create_before_destroy = true }
}
resource "aws_vpc_dhcp_options_association" "app" {
  count           = 2
  vpc_id          = aws_vpc.app[count.index].id
  dhcp_options_id = aws_vpc_dhcp_options.app.id
}
data "aws_vpc_dhcp_options" "app" {
  filter {
    name   = "dhcp-options-id"
    values = [aws_vpc_dhcp_options.app.id]
  }
}
output "default_id" { value = aws_default_vpc_dhcp_options.ambient.id }
output "default_domain" { value = data.aws_vpc_dhcp_options.ambient.domain_name }
output "options_id" { value = data.aws_vpc_dhcp_options.app.id }
output "vpcs" { value = aws_vpc.app[*].id }
output "associations" { value = aws_vpc_dhcp_options_association.app[*].id }
