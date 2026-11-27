terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
provider "aws" {
  region                      = "us-west-2"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
provider "aws" {
  alias                       = "source"
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_ebs_volume" "source" {
  provider          = aws.source
  availability_zone = "us-east-1a"
  size              = 8
  type              = "gp3"
}
resource "aws_ebs_snapshot" "root" {
  provider  = aws.source
  volume_id = aws_ebs_volume.source.id
}
resource "aws_ami" "source" {
  provider            = aws.source
  name                = "terraform-registered-ami"
  description         = "Source image"
  architecture        = "x86_64"
  virtualization_type = "hvm"
  root_device_name    = "/dev/sda1"
  ena_support         = true
  ebs_block_device {
    device_name           = "/dev/sda1"
    snapshot_id           = aws_ebs_snapshot.root.id
    volume_size           = 8
    volume_type           = "gp3"
    iops                  = 3000
    throughput            = 125
    delete_on_termination = true
  }
  tags = { Name = "Source image" }
}
resource "aws_ami_copy" "app" {
  name              = "terraform-copied-ami"
  source_ami_id     = aws_ami.source.id
  source_ami_region = "us-east-1"
  description       = var.label
  encrypted         = false
  tags              = { Name = var.label }
}
data "aws_ami" "app" {
  owners = ["self"]
  filter {
    name   = "image-id"
    values = [aws_ami_copy.app.id]
  }
}
data "aws_ami_ids" "app" {
  owners = ["self"]
  filter {
    name   = "image-id"
    values = [aws_ami_copy.app.id]
  }
}
resource "aws_vpc" "app" { cidr_block = "10.95.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.95.0.0/24"
  map_public_ip_on_launch = true
}
resource "aws_security_group" "app" {
  name        = "terraform-registered-ami"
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
  ami                         = aws_ami_copy.app.id
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  user_data                   = file("${path.module}/user-data.sh")
  root_block_device {
    volume_size = 9
    volume_type = "gp3"
  }
}
output "source" { value = aws_ebs_volume.source.id }
output "image" { value = data.aws_ami.app.id }
output "images" { value = data.aws_ami_ids.app.ids }
output "instance" { value = aws_instance.app.id }
output "address" { value = aws_instance.app.public_ip }
