terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}

variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}

variable "root_size" { default = 8 }
variable "instances" { default = 0 }
variable "reserved_count" { default = 2 }
variable "environment" { default = "development" }
variable "instance_type" { default = "t3.micro" }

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
  default_tags { tags = { Environment = "local" } }
}

resource "aws_vpc" "app" {
  cidr_block           = "10.86.0.0/16"
  enable_dns_hostnames = true
}

resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.86.0.0/24"
  map_public_ip_on_launch = true
}

resource "aws_security_group" "app" {
  name        = "terraform-batch-instance"
  description = "Guest application"
  vpc_id      = aws_vpc.app.id
}

resource "aws_vpc_security_group_ingress_rule" "app" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}

resource "aws_ec2_capacity_reservation" "app" {
  instance_type           = var.instance_type
  instance_platform       = "Linux/UNIX"
  availability_zone       = aws_subnet.app.availability_zone
  instance_count          = var.reserved_count
  instance_match_criteria = "targeted"
  tags                    = { Name = "local-capacity", Stage = var.environment }
}

resource "aws_instance" "app" {
  count = var.instances
  capacity_reservation_specification {
    capacity_reservation_target {
      capacity_reservation_id = aws_ec2_capacity_reservation.app.id
    }
  }
  ami                         = "ami-00000000000000001"
  instance_type               = var.instance_type
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  user_data                   = file("${path.module}/user-data.sh")
  root_block_device {
    volume_size = var.root_size
    volume_type = "gp3"
    encrypted   = false
  }
  metadata_options { http_endpoint = "disabled" }
  tags       = { Name = "rust-terraform-batch", Stage = var.environment }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}

output "instance_ids" { value = aws_instance.app[*].id }
output "subnet_id" { value = aws_subnet.app.id }
output "group_id" { value = aws_security_group.app.id }
output "capacity_id" { value = aws_ec2_capacity_reservation.app.id }
