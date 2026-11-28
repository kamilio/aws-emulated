terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "secondary" { default = 99 }
variable "swap" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}
resource "aws_vpc" "app" { cidr_block = "10.96.0.0/16" }
resource "aws_subnet" "app" {
  count                   = 2
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.96.${count.index}.0/24"
  map_public_ip_on_launch = true
}
resource "aws_internet_gateway" "app" { vpc_id = aws_vpc.app.id }
resource "aws_security_group" "app" {
  name   = "secondary-eip"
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
resource "aws_instance" "app" {
  count                  = 2
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.app[count.index].id
  vpc_security_group_ids = [aws_security_group.app.id]
  private_ip             = cidrhost(aws_subnet.app[count.index].cidr_block, 10)
  secondary_private_ips  = [for host in [99, 100] : cidrhost(aws_subnet.app[count.index].cidr_block, host)]
  user_data              = file("${path.module}/user-data.sh")
}
resource "aws_eip" "app" {
  count  = 2
  domain = "vpc"
}
resource "aws_eip_association" "app" {
  count                = 2
  allocation_id        = aws_eip.app[count.index].id
  network_interface_id = aws_instance.app[var.swap ? 1 - count.index : count.index].primary_network_interface_id
  private_ip_address   = cidrhost(aws_subnet.app[var.swap ? 1 - count.index : count.index].cidr_block, var.secondary)
  allow_reassociation  = true
  depends_on           = [aws_internet_gateway.app]
}
output "guests" {
  value = [for instance in aws_instance.app : {
    InstanceId       = instance.id
    PrivateIpAddress = instance.private_ip
    PublicIpAddress  = instance.public_ip
    interface        = instance.primary_network_interface_id
  }]
}
output "addresses" { value = aws_eip.app[*].public_ip }
output "allocations" { value = aws_eip.app[*].id }
output "associations" { value = aws_eip_association.app[*].id }
