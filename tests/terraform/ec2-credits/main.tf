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
variable "credits" { default = "standard" }
variable "template_credits" { default = "unlimited" }
variable "default_credits" { default = "standard" }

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
  # Inherited user data is managed by the launch template.
  lifecycle { ignore_changes = [user_data] }
  instance_type = "t3.micro"
  launch_template {
    id      = aws_launch_template.app.id
    version = "1"
  }
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  credit_specification { cpu_credits = var.credits }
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

resource "aws_ec2_default_credit_specification" "app" {
  instance_family = "t3"
  cpu_credits     = var.default_credits
}
resource "aws_launch_template" "app" {
  name          = "terraform-credit-template"
  image_id      = "ami-00000000000000001"
  instance_type = "t3.micro"
  user_data     = base64encode(file("${path.module}/user-data.sh"))
  credit_specification { cpu_credits = var.template_credits }
  depends_on = [aws_ec2_default_credit_specification.app]
}
output "template_id" { value = aws_launch_template.app.id }
output "template_version" { value = aws_launch_template.app.latest_version }
