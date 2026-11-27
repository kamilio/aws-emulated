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
variable "instance_type" { default = "c6i.xlarge" }
variable "cores" { default = 1 }
variable "threads" { default = 1 }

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
  instance_type               = var.instance_type
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  user_data                   = file("${path.module}/user-data.sh")
  cpu_options {
    core_count       = var.cores
    threads_per_core = var.threads
    amd_sev_snp      = "disabled"
  }
  root_block_device {
    volume_size = var.root_size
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

data "aws_ec2_instance_type" "app" { instance_type = var.instance_type }
output "valid_cores" { value = data.aws_ec2_instance_type.app.valid_cores }
output "valid_threads" { value = data.aws_ec2_instance_type.app.valid_threads_per_core }
output "default_cpus" { value = data.aws_ec2_instance_type.app.default_vcpus }
