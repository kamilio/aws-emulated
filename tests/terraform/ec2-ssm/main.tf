terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "image" { default = "ami-00000000000000001" }
variable "capacity" { default = 1 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    autoscaling = lookup(var.service_endpoints, "autoscaling", var.endpoint)
    ec2         = lookup(var.service_endpoints, "ec2", var.endpoint)
    ssm         = lookup(var.service_endpoints, "ssm", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_vpc" "app" { cidr_block = "10.86.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id     = aws_vpc.app.id
  cidr_block = "10.86.0.0/24"
}
resource "aws_security_group" "app" {
  name        = "terraform-asg-instance"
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
resource "aws_ssm_parameter" "image" {
  name      = "/terraform/image"
  type      = "String"
  data_type = "aws:ec2:image"
  value     = var.image
}
resource "aws_launch_template" "app" {
  name                   = "terraform-asg-app"
  description            = "SSM AMI alias"
  update_default_version = true
  image_id               = "resolve:ssm:${aws_ssm_parameter.image.name}"
  instance_type          = "t3.micro"
  user_data              = filebase64("${path.module}/user-data.sh")
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
    instance_metadata_tags      = "enabled"
  }
  network_interfaces {
    device_index                = 0
    subnet_id                   = aws_subnet.app.id
    security_groups             = [aws_security_group.app.id]
    associate_public_ip_address = true
    delete_on_termination       = true
  }
  block_device_mappings {
    device_name = "/dev/vda"
    ebs {
      volume_size           = 25
      volume_type           = "gp3"
      delete_on_termination = true
    }
  }
  tag_specifications {
    resource_type = "volume"
    tags          = { Source = "template" }
  }
  tags = { Name = "local-launch-template" }
}
resource "aws_autoscaling_group" "app" {
  name                      = "terraform-local-asg"
  min_size                  = 0
  max_size                  = 2
  desired_capacity          = var.capacity
  health_check_grace_period = 0
  health_check_type         = "EC2"
  wait_for_capacity_timeout = "3m"
  force_delete              = true
  vpc_zone_identifier       = [aws_subnet.app.id]
  launch_template {
    id      = aws_launch_template.app.id
    version = "$Latest"
  }
  tag {
    key                 = "Name"
    value               = "terraform-autoscaling-guest"
    propagate_at_launch = true
  }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}
output "group_name" { value = aws_autoscaling_group.app.name }
output "template_id" { value = aws_launch_template.app.id }
output "version" { value = aws_launch_template.app.latest_version }

output "parameter" { value = aws_ssm_parameter.image.name }
