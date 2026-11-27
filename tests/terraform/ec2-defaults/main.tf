terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "public" { default = true }
variable "environment" { default = "development" }
variable "force_destroy" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { Environment = var.environment } }
}
resource "aws_default_vpc" "app" {
  enable_dns_hostnames = var.public
  force_destroy        = var.force_destroy
  tags                 = { Name = "local-default-vpc" }
}
resource "aws_default_subnet" "app" {
  for_each                = toset(["us-east-1a", "us-east-1b", "us-east-1c", "us-east-1d", "us-east-1e", "us-east-1f"])
  availability_zone       = each.value
  map_public_ip_on_launch = var.public
  force_destroy           = true
  tags                    = { Name = "local-default-${each.value}" }
  depends_on              = [aws_default_vpc.app]
}
data "aws_vpc" "app" {
  default    = true
  depends_on = [aws_default_vpc.app]
}
data "aws_subnets" "app" {
  filter {
    name   = "vpc-id"
    values = [aws_default_vpc.app.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
  depends_on = [aws_default_subnet.app]
}
output "vpc_id" { value = aws_default_vpc.app.id }
output "discovered_vpc" { value = data.aws_vpc.app.id }
output "adopted_vpc" { value = aws_default_vpc.app.existing_default_vpc }
output "subnets" { value = { for zone, subnet in aws_default_subnet.app : zone => subnet.id } }
output "discovered_subnets" { value = sort(data.aws_subnets.app.ids) }
