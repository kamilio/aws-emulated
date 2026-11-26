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

variable "public_key" { type = string }
variable "label" { default = "initial" }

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
  cidr_block           = "10.95.0.0/16"
  enable_dns_hostnames = true
}

resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.95.0.0/24"
  map_public_ip_on_launch = true
}

resource "aws_security_group" "app" {
  name        = "terraform-ssh-instance"
  description = "Guest SSH"
  vpc_id      = aws_vpc.app.id
}

resource "aws_vpc_security_group_ingress_rule" "app" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 2222
  to_port           = 2222
  cidr_ipv4         = "127.0.0.0/8"
}

resource "aws_key_pair" "login" {
  key_name   = "terraform-guest-login"
  public_key = var.public_key
  tags       = { Name = var.label }
}

data "aws_key_pair" "login" {
  key_pair_id        = aws_key_pair.login.key_pair_id
  include_public_key = true
}

resource "aws_instance" "app" {
  ami                         = "ami-00000000000000001"
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  key_name                    = aws_key_pair.login.key_name
  user_data                   = <<-SCRIPT
    #!/bin/sh
    set -eu
    printf 'Port 2222\n' > /etc/ssh/sshd_config.d/local-test-port.conf
    systemctl restart ssh
  SCRIPT
  lifecycle { replace_triggered_by = [aws_key_pair.login.key_pair_id] }
  root_block_device {
    volume_size = 8
    volume_type = "gp3"
    encrypted   = false
  }
  metadata_options { http_endpoint = "disabled" }
  tags       = { Name = "rust-terraform-guest" }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}

output "instance_id" { value = aws_instance.app.id }
output "public_ip" { value = aws_instance.app.public_ip }
output "volume_id" { value = aws_instance.app.root_block_device[0].volume_id }

output "key_pair_id" { value = aws_key_pair.login.key_pair_id }
output "public_key" { value = data.aws_key_pair.login.public_key }
