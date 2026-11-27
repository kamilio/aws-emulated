terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "capacity" { default = 1 }
variable "maximum" { default = 3 }
variable "zone" { default = "America/New_York" }
variable "recurrence" { default = "30 8 * * MON-FRI" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    autoscaling = var.endpoint
    ec2         = var.endpoint
  }
}
resource "aws_vpc" "app" { cidr_block = "10.83.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id     = aws_vpc.app.id
  cidr_block = "10.83.0.0/24"
}
resource "aws_launch_template" "app" {
  name          = "scheduled-app"
  image_id      = "ami-00000000000000001"
  instance_type = "t3.micro"
}
resource "aws_autoscaling_group" "app" {
  name                = "scheduled-app"
  min_size            = 0
  max_size            = 3
  desired_capacity    = 0
  force_delete        = true
  vpc_zone_identifier = [aws_subnet.app.id]
  launch_template {
    id      = aws_launch_template.app.id
    version = "$Latest"
  }
  lifecycle { ignore_changes = [desired_capacity] }
}
resource "aws_autoscaling_schedule" "workday" {
  scheduled_action_name  = "workday"
  autoscaling_group_name = aws_autoscaling_group.app.name
  start_time             = "2099-01-01T00:00:00Z"
  end_time               = "2099-12-31T00:00:00Z"
  recurrence             = var.recurrence
  time_zone              = var.zone
  min_size               = 0
  max_size               = var.maximum
  desired_capacity       = var.capacity
}
output "group" { value = aws_autoscaling_group.app.name }
output "name" { value = aws_autoscaling_schedule.workday.scheduled_action_name }
output "arn" { value = aws_autoscaling_schedule.workday.arn }
