terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "greeting" { default = "original" }
variable "capacity" { default = 1 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    autoscaling = var.endpoint
    ec2         = var.endpoint
    sts         = var.endpoint
    iam         = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "app" { cidr_block = "10.94.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id     = aws_vpc.app.id
  cidr_block = "10.94.0.0/24"
}
resource "aws_security_group" "app" {
  name        = "module-asg-application"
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
module "workers" {
  source  = "terraform-aws-modules/autoscaling/aws"
  version = "9.3.2"

  name                            = "local-module-workers"
  use_name_prefix                 = false
  launch_template_use_name_prefix = false
  update_default_version          = true
  image_id                        = "ami-00000000000000001"
  instance_type                   = "t3.micro"
  user_data                       = base64encode(replace(file("${path.module}/user-data.sh"), "Terraform launched a real Linux application", var.greeting))
  min_size                        = 1
  max_size                        = 2
  desired_capacity                = var.capacity
  default_instance_warmup         = 0
  health_check_grace_period       = 0
  health_check_type               = "EC2"
  wait_for_capacity_timeout       = "3m"
  force_delete                    = true
  vpc_zone_identifier             = [aws_subnet.app.id]
  create_iam_instance_profile     = true
  iam_role_name                   = "local-module-workers"
  network_interfaces = [{
    device_index                = 0
    associate_public_ip_address = true
    delete_on_termination       = true
    security_groups             = [aws_security_group.app.id]
  }]
  instance_refresh = {
    strategy = "Rolling"
    preferences = {
      min_healthy_percentage = 100
      max_healthy_percentage = 200
      instance_warmup        = 2
      skip_matching          = true
    }
  }
  tags       = { Environment = "local", Greeting = var.greeting }
  depends_on = [aws_vpc_security_group_ingress_rule.app]
}
output "group_name" { value = module.workers.autoscaling_group_name }
output "template_id" { value = module.workers.launch_template_id }
output "version" { value = module.workers.launch_template_latest_version }
