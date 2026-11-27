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

variable "environment" { default = "development" }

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

resource "aws_default_vpc" "app" {
  tags = { Name = "default-guest-network" }
}
resource "aws_default_subnet" "app" {
  availability_zone = "us-east-1c"
  depends_on        = [aws_default_vpc.app]
}

resource "aws_security_group" "app" {
  name        = "terraform-local-instance"
  description = "Guest application"
  depends_on  = [aws_default_vpc.app]
}

resource "aws_vpc_security_group_ingress_rule" "app" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}

resource "aws_instance" "app" {
  ami               = "ami-00000000000000001"
  instance_type     = "t3.micro"
  availability_zone = aws_default_subnet.app.availability_zone
  security_groups   = [aws_security_group.app.name]
  user_data         = file("${path.module}/user-data.sh")
  root_block_device {
    volume_size = 8
    volume_type = "gp3"
    encrypted   = false
  }
  metadata_options { http_endpoint = "disabled" }
  tags       = { Name = "rust-terraform-guest", Environment = var.environment }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}

output "instance_id" { value = aws_instance.app.id }
output "public_ip" { value = aws_instance.app.public_ip }
output "volume_id" { value = aws_instance.app.root_block_device[0].volume_id }

output "vpc_id" { value = aws_default_vpc.app.id }
output "subnet_id" { value = aws_default_subnet.app.id }
output "security_group" { value = aws_security_group.app.id }
