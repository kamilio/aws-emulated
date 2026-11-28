terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "swap" { default = false }
variable "label" { default = "initial" }
variable "native" { default = false }
variable "separate_bindings" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "123456789012"
  secret_key                  = "local"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
}
resource "aws_vpc" "app" {
  cidr_block           = "10.77.0.0/16"
  enable_dns_hostnames = true
}
resource "aws_subnet" "app" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.77.0.0/24"
  availability_zone = "us-east-1a"
}
resource "aws_internet_gateway" "app" { vpc_id = aws_vpc.app.id }
resource "aws_security_group" "app" {
  name   = "elastic-ip"
  vpc_id = aws_vpc.app.id
  ingress {
    protocol    = "tcp"
    from_port   = 8080
    to_port     = 8080
    cidr_blocks = ["127.0.0.0/8"]
  }
  egress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "aws_network_interface" "app" {
  count           = 2
  subnet_id       = aws_subnet.app.id
  security_groups = [aws_security_group.app.id]
}
resource "aws_eip" "inline" {
  domain            = "vpc"
  network_interface = var.separate_bindings ? null : aws_network_interface.app[var.swap ? 1 : 0].id
  tags              = { Name = var.label }
  depends_on        = [aws_internet_gateway.app]
}
resource "aws_eip" "separate" {
  domain = "vpc"
  tags   = { Name = var.label }
}
resource "aws_eip_association" "app" {
  allocation_id        = aws_eip.separate.id
  network_interface_id = aws_network_interface.app[var.swap ? 0 : 1].id
  allow_reassociation  = true
  depends_on           = [aws_internet_gateway.app]
}
resource "aws_eip_association" "inline" {
  count                = var.separate_bindings ? 1 : 0
  allocation_id        = aws_eip.inline.id
  network_interface_id = aws_network_interface.app[var.swap ? 1 : 0].id
  allow_reassociation  = true
  depends_on           = [aws_internet_gateway.app]
}
resource "aws_instance" "app" {
  count         = var.native ? 2 : 0
  ami           = "ami-00000000000000001"
  instance_type = "t3.micro"
  user_data     = file("${path.module}/user-data.sh")
  network_interface {
    network_interface_id  = aws_network_interface.app[count.index].id
    device_index          = 0
    delete_on_termination = false
  }
  depends_on = [aws_eip.inline, aws_eip_association.app, aws_eip_association.inline]
}
output "allocations" { value = [aws_eip.inline.id, aws_eip.separate.id] }
output "addresses" { value = [aws_eip.inline.public_ip, aws_eip.separate.public_ip] }
output "interfaces" { value = aws_network_interface.app[*].id }
output "instances" { value = aws_instance.app[*].id }
output "association" { value = aws_eip_association.app.id }
