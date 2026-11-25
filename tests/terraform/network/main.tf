terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.70.0"
    }
  }
}

variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2   = var.endpoint
    kafka = var.endpoint
    sqs   = var.endpoint
    sts   = var.endpoint
  }
  default_tags {
    tags = { Environment = "local" }
  }
}

resource "aws_vpc" "app" {
  cidr_block           = "10.89.0.0/16"
  enable_dns_hostnames = true
  tags                 = { Name = "rust-terraform" }
}

resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.89.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}

resource "aws_security_group" "kafka" {
  name        = "rust-terraform-kafka"
  description = "Local Kafka brokers"
  vpc_id      = aws_vpc.app.id
}

resource "aws_vpc_security_group_ingress_rule" "kafka" {
  security_group_id = aws_security_group.kafka.id
  cidr_ipv4         = aws_vpc.app.cidr_block
  ip_protocol       = "tcp"
  from_port         = var.ingress_port
  to_port           = var.ingress_port
}

output "vpc_id" { value = aws_vpc.app.id }
output "security_group_rule_id" { value = aws_vpc_security_group_ingress_rule.kafka.id }

variable "ingress_port" {
  type    = number
  default = 9092
}

variable "secondary_ip_count" {
  type    = number
  default = 1
}

resource "aws_network_interface" "app" {
  subnet_id         = aws_subnet.app[0].id
  security_groups   = [aws_security_group.kafka.id]
  source_dest_check = false
  private_ips_count = var.secondary_ip_count
  description       = "local application interface"
  tags              = { Name = "rust-terraform-interface" }
}

output "private_ip" { value = aws_network_interface.app.private_ip }

variable "route_table_index" {
  type    = number
  default = 0
}

variable "route_to_interface" {
  type    = bool
  default = false
}

resource "aws_internet_gateway" "app" {
  vpc_id = aws_vpc.app.id
  tags   = { Name = "local gateway" }
}

resource "aws_route_table" "app" {
  count  = 2
  vpc_id = aws_vpc.app.id
  tags   = { Name = "local route table ${count.index}" }
}

resource "aws_route" "app" {
  route_table_id         = aws_route_table.app[0].id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = var.route_to_interface ? null : aws_internet_gateway.app.id
  network_interface_id   = var.route_to_interface ? aws_network_interface.app.id : null
}

resource "aws_route_table_association" "app" {
  subnet_id      = aws_subnet.app[0].id
  route_table_id = aws_route_table.app[var.route_table_index].id
}
