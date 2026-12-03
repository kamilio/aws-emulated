terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}

variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}

variable "service_endpoints" {
  type    = map(string)
  default = {}
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam = lookup(var.service_endpoints, "iam", var.endpoint)
    ec2 = lookup(var.service_endpoints, "ec2", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}

resource "aws_vpc" "app" {
  cidr_block           = "10.95.0.0/16"
  enable_dns_hostnames = true
}

resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.95.0.0/24"
  map_public_ip_on_launch = true
}

resource "aws_security_group" "app" {
  name        = "terraform-local-instance"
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

resource "aws_instance" "app" {
  ami                         = "ami-00000000000000001"
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  user_data                   = file("${path.module}/user-data.sh")
  root_block_device {
    volume_size = 8
    volume_type = "gp3"
    encrypted   = false
  }
  iam_instance_profile = aws_iam_instance_profile.roles[var.profile].name
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = var.tokens
    http_put_response_hop_limit = 2
    instance_metadata_tags      = "enabled"
  }
  tags       = { Name = "rust-terraform-guest" }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}

output "instance_id" { value = aws_instance.app.id }
output "public_ip" { value = aws_instance.app.public_ip }
output "volume_id" { value = aws_instance.app.root_block_device[0].volume_id }

variable "profile" { default = "first" }
variable "tokens" { default = "required" }
resource "aws_iam_role" "roles" {
  for_each           = toset(["first", "second"])
  name               = "terraform-ec2-${each.key}"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_iam_instance_profile" "roles" {
  for_each = aws_iam_role.roles
  name     = each.value.name
  role     = each.value.name
}
output "profile" { value = aws_iam_instance_profile.roles[var.profile].arn }
