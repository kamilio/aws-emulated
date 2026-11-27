terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
data "aws_ami" "app" {
  owners = ["self"]
  filter {
    name   = "image-id"
    values = [aws_ami_from_instance.app.id]
  }
}
data "aws_ami_ids" "app" {
  owners = ["self"]
  filter {
    name   = "image-id"
    values = [aws_ami_from_instance.app.id]
  }
}
resource "aws_vpc" "app" { cidr_block = "10.95.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.95.0.0/24"
  map_public_ip_on_launch = true
}
resource "aws_security_group" "app" {
  name        = "terraform-captured-ami"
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
resource "aws_instance" "source" {
  ami                         = "ami-00000000000000001"
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  user_data                   = file("${path.module}/user-data.sh")
}
variable "without_reboot" { default = false }
resource "aws_ami_from_instance" "app" {
  name                    = "terraform-captured-ami"
  description             = var.label
  source_instance_id      = aws_instance.source.id
  snapshot_without_reboot = var.without_reboot
  tags                    = { Name = var.label }
}
resource "aws_instance" "app" {
  ami                         = aws_ami_from_instance.app.id
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  root_block_device {
    volume_size = 9
    volume_type = "gp3"
  }
}
output "source" { value = aws_instance.source.id }
output "source_address" { value = aws_instance.source.public_ip }
output "image" { value = data.aws_ami.app.id }
output "images" { value = data.aws_ami_ids.app.ids }
output "instance" { value = aws_instance.app.id }
output "address" { value = aws_instance.app.public_ip }
