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

variable "volume_size" { default = 1 }
variable "device" { default = "/dev/sdf" }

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
  name        = "terraform-volume-instance"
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
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app.id
  vpc_security_group_ids      = [aws_security_group.app.id]
  associate_public_ip_address = true
  user_data                   = file("${path.module}/user-data.sh")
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

resource "aws_ebs_volume" "data" {
  availability_zone = aws_subnet.app.availability_zone
  size              = var.volume_size
  type              = "gp3"
  tags              = { Name = "application-data" }
}
resource "aws_volume_attachment" "data" {
  device_name = var.device
  volume_id   = aws_ebs_volume.data.id
  instance_id = aws_instance.app.id
}
output "data_volume_id" { value = aws_ebs_volume.data.id }
