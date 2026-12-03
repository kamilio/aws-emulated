terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "greeting" { default = "version-one" }
variable "capacity" { default = 1 }
variable "verify_roles" { default = false }
variable "custom_role" { default = false }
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
    iam         = lookup(var.service_endpoints, "iam", var.endpoint)
    sts         = lookup(var.service_endpoints, "sts", var.endpoint)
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
resource "aws_launch_template" "app" {
  name                   = "terraform-asg-app"
  description            = var.greeting
  update_default_version = true
  image_id               = "ami-00000000000000001"
  instance_type          = "t3.micro"
  user_data              = base64encode(replace(file("${path.module}/user-data.sh"), "Terraform launched a real Linux application", var.greeting))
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
  tag_specifications {
    resource_type = "volume"
    tags          = { Source = "template" }
  }
  tags = { Name = "local-launch-template" }
}
resource "aws_iam_service_linked_role" "custom" {
  count            = var.verify_roles ? 1 : 0
  aws_service_name = "autoscaling.amazonaws.com"
  custom_suffix    = "terraform-local"
}
data "aws_iam_role" "default" {
  count      = var.verify_roles ? 1 : 0
  name       = "AWSServiceRoleForAutoScaling"
  depends_on = [aws_autoscaling_group.app]
}
resource "aws_autoscaling_group" "app" {
  service_linked_role_arn   = var.verify_roles ? (var.custom_role ? aws_iam_service_linked_role.custom[0].arn : "arn:aws:iam::000000000000:role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling") : null
  name                      = "terraform-local-asg"
  min_size                  = 0
  max_size                  = 3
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

output "default_role_id" { value = var.verify_roles ? data.aws_iam_role.default[0].unique_id : null }
output "custom_role_arn" { value = var.verify_roles ? aws_iam_service_linked_role.custom[0].arn : null }
