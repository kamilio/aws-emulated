terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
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
}
data "aws_vpc" "app" { default = true }
data "aws_subnets" "app" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.app.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}
data "aws_security_group" "app" {
  name   = "default"
  vpc_id = data.aws_vpc.app.id
}
data "aws_internet_gateway" "app" {
  filter {
    name   = "attachment.vpc-id"
    values = [data.aws_vpc.app.id]
  }
}
resource "aws_vpc_security_group_ingress_rule" "app" {
  security_group_id = data.aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}
resource "aws_instance" "app" {
  ami           = "ami-00000000000000001"
  instance_type = "t3.micro"
  user_data     = file("${path.module}/user-data.sh")
  metadata_options { http_endpoint = "disabled" }
  tags       = { Environment = var.environment }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}
output "vpc_id" { value = data.aws_vpc.app.id }
output "subnets" { value = sort(data.aws_subnets.app.ids) }
output "security_group" { value = data.aws_security_group.app.id }
output "gateway_id" { value = data.aws_internet_gateway.app.id }
output "instance_id" { value = aws_instance.app.id }
output "public_ip" { value = aws_instance.app.public_ip }
output "volume_id" { value = aws_instance.app.root_block_device[0].volume_id }
