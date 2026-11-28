terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "secondary" { default = 99 }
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
resource "aws_security_group" "app" {
  name   = "secondary-addresses"
  vpc_id = aws_vpc.app.id
  ingress {
    protocol  = "-1"
    from_port = 0
    to_port   = 0
    self      = true
  }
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
  secondary_private_ips  = [cidrhost(aws_subnet.app[count.index].cidr_block, var.secondary)]
  user_data              = file("${path.module}/user-data.sh")
}
output "guests" {
  value = [for instance in aws_instance.app : {
    InstanceId       = instance.id
    PrivateIpAddress = instance.private_ip
    PublicIpAddress  = instance.public_ip
    secondary        = one(instance.secondary_private_ips)
  }]
}
