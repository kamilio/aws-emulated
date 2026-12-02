terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "adjustment" { default = 1 }
variable "aggregation" { default = "Average" }
variable "boundary" { default = 10 }
variable "kind" { default = "StepScaling" }
variable "warmup" { default = 15 }
variable "enabled" { default = true }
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
  }
}
resource "aws_vpc" "app" { cidr_block = "10.83.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id     = aws_vpc.app.id
  cidr_block = "10.83.0.0/24"
}
resource "aws_launch_template" "app" {
  name          = "policy-app"
  image_id      = "ami-00000000000000001"
  instance_type = "t3.micro"
}
resource "aws_autoscaling_group" "app" {
  name                    = "policy-app"
  min_size                = 0
  max_size                = 3
  desired_capacity        = 0
  force_delete            = true
  default_instance_warmup = 60
  vpc_zone_identifier     = [aws_subnet.app.id]
  launch_template {
    id      = aws_launch_template.app.id
    version = "$Latest"
  }
  lifecycle { ignore_changes = [desired_capacity] }
}
resource "aws_autoscaling_policy" "app" {
  name                      = "capacity"
  autoscaling_group_name    = aws_autoscaling_group.app.name
  policy_type               = var.kind
  adjustment_type           = "ChangeInCapacity"
  scaling_adjustment        = var.kind == "SimpleScaling" ? var.adjustment : null
  estimated_instance_warmup = var.kind == "StepScaling" ? var.warmup : null
  metric_aggregation_type   = var.kind == "StepScaling" ? var.aggregation : null
  enabled                   = var.enabled
  dynamic "step_adjustment" {
    for_each = var.kind == "StepScaling" ? [1] : []
    content {
      metric_interval_lower_bound = 0
      metric_interval_upper_bound = var.boundary
      scaling_adjustment          = var.adjustment
    }
  }
  dynamic "step_adjustment" {
    for_each = var.kind == "StepScaling" ? [1] : []
    content {
      metric_interval_lower_bound = var.boundary
      scaling_adjustment          = var.adjustment + 1
    }
  }
}
resource "aws_cloudwatch_metric_alarm" "app" {
  alarm_name          = "policy-requests"
  namespace           = "LocalApplication"
  metric_name         = "Requests"
  statistic           = "Average"
  period              = 60
  evaluation_periods  = 1
  threshold           = 10
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "ignore"
  actions_enabled     = false
  alarm_actions       = [aws_autoscaling_policy.app.arn]
}
output "group" { value = aws_autoscaling_group.app.name }
output "policy" { value = aws_autoscaling_policy.app.name }
output "arn" { value = aws_autoscaling_policy.app.arn }
