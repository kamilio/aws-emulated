terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "peer_region" { default = "us-west-2" }
variable "dns" { default = false }
variable "label" { default = "initial" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "123456789012"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
}
provider "aws" {
  alias                       = "peer"
  region                      = var.peer_region
  access_key                  = "234567890123"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
}
resource "aws_vpc" "requester" { cidr_block = "10.61.0.0/16" }
resource "aws_vpc" "accepter" {
  provider   = aws.peer
  cidr_block = "10.62.0.0/16"
}
resource "aws_vpc_peering_connection" "app" {
  vpc_id        = aws_vpc.requester.id
  peer_vpc_id   = aws_vpc.accepter.id
  peer_owner_id = "234567890123"
  peer_region   = var.peer_region
  tags          = { Name = "requester-${var.label}" }
}
resource "aws_vpc_peering_connection_accepter" "app" {
  provider                  = aws.peer
  vpc_peering_connection_id = aws_vpc_peering_connection.app.id
  auto_accept               = true
  tags                      = { Name = "accepter-${var.label}" }
}
resource "aws_vpc_peering_connection_options" "requester" {
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.app.id
  requester { allow_remote_vpc_dns_resolution = var.dns }
}
resource "aws_vpc_peering_connection_options" "accepter" {
  provider                  = aws.peer
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.app.id
  accepter { allow_remote_vpc_dns_resolution = var.dns }
}
resource "aws_route" "requester" {
  route_table_id            = aws_vpc.requester.main_route_table_id
  destination_cidr_block    = aws_vpc.accepter.cidr_block
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.app.id
}
resource "aws_route" "accepter" {
  provider                  = aws.peer
  route_table_id            = aws_vpc.accepter.main_route_table_id
  destination_cidr_block    = aws_vpc.requester.cidr_block
  vpc_peering_connection_id = aws_vpc_peering_connection_accepter.app.id
}
data "aws_vpc_peering_connection" "app" {
  id = aws_vpc_peering_connection_accepter.app.id
}
output "peering" { value = data.aws_vpc_peering_connection.app.id }
output "tables" { value = [aws_vpc.requester.main_route_table_id, aws_vpc.accepter.main_route_table_id] }
