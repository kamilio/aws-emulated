terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "listener_port" { default = 8081 }
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "greeting" { default = "version-one" }
variable "target" { default = 4 }
variable "enabled" { default = true }
variable "warmup" { default = 600 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatch  = lookup(var.service_endpoints, "cloudwatch", var.endpoint)
    autoscaling = lookup(var.service_endpoints, "autoscaling", var.endpoint)
    ec2         = lookup(var.service_endpoints, "ec2", var.endpoint)
    elbv2       = lookup(var.service_endpoints, "elasticloadbalancing", var.endpoint)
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
    associate_public_ip_address = false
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
resource "aws_autoscaling_group" "app" {
  name                      = "terraform-local-asg"
  min_size                  = 0
  max_size                  = 2
  desired_capacity          = 1
  health_check_grace_period = 0
  health_check_type         = "EC2"
  wait_for_capacity_timeout = "3m"
  force_delete              = true
  lifecycle { ignore_changes = [desired_capacity] }
  vpc_zone_identifier = [aws_subnet.app.id, aws_subnet.second.id]
  target_group_arns   = [aws_lb_target_group.app.arn]
  launch_template {
    id      = aws_launch_template.app.id
    version = "$Latest"
  }
  tag {
    key                 = "Name"
    value               = "terraform-autoscaling-guest"
    propagate_at_launch = true
  }
}
output "group_name" { value = aws_autoscaling_group.app.name }
output "template_id" { value = aws_launch_template.app.id }
output "version" { value = aws_launch_template.app.latest_version }

resource "aws_subnet" "second" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.86.1.0/24"
  availability_zone = "us-east-1b"
}
resource "aws_lb" "app" {
  name               = "terraform-scaling-alb"
  internal           = true
  load_balancer_type = "application"
  subnets            = [aws_subnet.app.id, aws_subnet.second.id]
}
resource "aws_lb_target_group" "app" {
  name                 = "terraform-scaling-targets"
  port                 = 8080
  protocol             = "HTTP"
  vpc_id               = aws_vpc.app.id
  deregistration_delay = 2
  health_check {
    path                = "/"
    interval            = 5
    timeout             = 2
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.listener_port
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
output "address" { value = aws_lb.app.dns_name }
output "target_group_arn" { value = aws_lb_target_group.app.arn }

resource "aws_autoscaling_policy" "requests" {
  name                      = "alb-requests"
  autoscaling_group_name    = aws_autoscaling_group.app.name
  policy_type               = "TargetTrackingScaling"
  estimated_instance_warmup = var.warmup
  enabled                   = var.enabled
  target_tracking_configuration {
    target_value = var.target
    predefined_metric_specification {
      predefined_metric_type = "ALBRequestCountPerTarget"
      resource_label         = "${aws_lb.app.arn_suffix}/${aws_lb_target_group.app.arn_suffix}"
    }
  }
}
output "policy_arn" { value = aws_autoscaling_policy.requests.arn }
output "policy_name" { value = aws_autoscaling_policy.requests.name }
output "load_balancer_arn" { value = aws_lb.app.arn }
