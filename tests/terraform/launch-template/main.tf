terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "greeting" { default = "version-one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam = var.endpoint
    ec2 = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_vpc" "app" { cidr_block = "10.90.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id     = aws_vpc.app.id
  cidr_block = "10.90.0.0/24"
}
resource "aws_security_group" "app" {
  name        = "terraform-template-instance"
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
resource "aws_iam_role" "app" {
  name               = "terraform-template-role"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_iam_instance_profile" "app" {
  name = aws_iam_role.app.name
  role = aws_iam_role.app.name
}
resource "aws_launch_template" "app" {
  name                   = "terraform-template-app"
  description            = var.greeting
  update_default_version = true
  image_id               = "ami-00000000000000001"
  instance_type          = "t3.micro"
  user_data              = base64encode(replace(file("${path.module}/user-data.sh"), "Terraform launched a real Linux application", var.greeting))
  iam_instance_profile { name = aws_iam_instance_profile.app.name }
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
      volume_size           = 8
      volume_type           = "gp3"
      delete_on_termination = true
    }
  }
  block_device_mappings {
    device_name = "/dev/sdf"
    ebs {
      volume_size           = 1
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
resource "aws_instance" "app" {
  # Provider 6.70 reads inherited data into its optional user_data argument.
  # Keep this field managed by the launch template.
  lifecycle { ignore_changes = [user_data] }
  launch_template {
    id      = aws_launch_template.app.id
    version = aws_launch_template.app.latest_version
  }
  tags       = { Name = "local-template-guest" }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}
output "template_id" { value = aws_launch_template.app.id }
output "version" { value = aws_launch_template.app.latest_version }
output "instance_id" { value = aws_instance.app.id }
output "public_ip" { value = aws_instance.app.public_ip }

output "data_volumes" { value = { for v in aws_instance.app.ebs_block_device : v.device_name => v.volume_id } }
