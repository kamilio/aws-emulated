terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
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
resource "aws_vpc" "app" {
  cidr_block = "10.94.0.0/16"
}
resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.94.0.0/24"
  map_public_ip_on_launch = true
}
resource "aws_security_group" "app" {
  name        = "terraform-fleet-application"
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
resource "aws_ec2_capacity_reservation" "app" {
  instance_type           = "t3.micro"
  instance_platform       = "Linux/UNIX"
  availability_zone       = aws_subnet.app.availability_zone
  instance_count          = 2
  instance_match_criteria = "targeted"
}
resource "aws_launch_template" "app" {
  name          = "terraform-native-fleet"
  image_id      = "ami-00000000000000001"
  instance_type = "t3.micro"
  user_data     = filebase64("${path.module}/user-data.sh")
  network_interfaces {
    device_index                = 0
    subnet_id                   = aws_subnet.app.id
    security_groups             = [aws_security_group.app.id]
    associate_public_ip_address = true
    delete_on_termination       = true
  }
  block_device_mappings {
    device_name = "/dev/sda1"
    ebs {
      volume_type           = "gp3"
      volume_size           = 8
      delete_on_termination = true
    }
  }
  capacity_reservation_specification {
    capacity_reservation_target {
      capacity_reservation_id = aws_ec2_capacity_reservation.app.id
    }
  }
  tag_specifications {
    resource_type = "instance"
    tags          = { Name = "terraform-fleet-guest" }
  }
}
resource "aws_ec2_fleet" "app" {
  type                = "instant"
  terminate_instances = true
  launch_template_config {
    launch_template_specification {
      launch_template_id = aws_launch_template.app.id
      version            = aws_launch_template.app.latest_version
    }
  }
  target_capacity_specification {
    total_target_capacity        = 2
    default_target_capacity_type = "on-demand"
  }
  tags       = { Name = "native-fleet", Stage = var.environment }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}
output "fleet_id" { value = aws_ec2_fleet.app.id }
output "capacity_id" { value = aws_ec2_capacity_reservation.app.id }
