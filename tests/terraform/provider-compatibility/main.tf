terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "content" { default = "configuration-v1" }
variable "visibility" { default = 10 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3             = var.endpoint
    ec2            = var.endpoint
    sqs            = var.endpoint
    sns            = var.endpoint
    dynamodb       = var.endpoint
    iam            = var.endpoint
    ssm            = var.endpoint
    secretsmanager = var.endpoint
    sts            = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform", Environment = var.environment } }
}
resource "aws_vpc" "app" {
  cidr_block           = "10.62.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
}
resource "aws_subnet" "app" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.62.0.0/24"
  availability_zone = "us-east-1a"
}
resource "aws_security_group" "app" {
  name   = "provider-compatibility"
  vpc_id = aws_vpc.app.id
  ingress {
    protocol    = "tcp"
    from_port   = 8080
    to_port     = 8080
    cidr_blocks = ["127.0.0.0/8"]
  }
  egress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "aws_iam_role" "app" {
  name = "provider-compatibility"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole"
  }] })
}
resource "aws_iam_instance_profile" "app" {
  name = "provider-compatibility"
  role = aws_iam_role.app.name
}
resource "aws_launch_template" "app" {
  name                   = "provider-compatibility"
  image_id               = "ami-00000000000000001"
  instance_type          = "t3.micro"
  update_default_version = true
  user_data              = base64encode("#!/bin/sh\necho ${var.environment}\n")
  iam_instance_profile { arn = aws_iam_instance_profile.app.arn }
  vpc_security_group_ids = [aws_security_group.app.id]
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  tag_specifications {
    resource_type = "instance"
    tags          = { Environment = var.environment }
  }
}
resource "aws_s3_bucket" "config" {
  bucket        = "provider-compatibility-config"
  force_destroy = true
}
resource "aws_s3_bucket_versioning" "config" {
  bucket = aws_s3_bucket.config.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_sqs_queue" "events" {
  name                       = "provider-compatibility-events"
  visibility_timeout_seconds = var.visibility
  sqs_managed_sse_enabled    = true
}
resource "aws_sns_topic" "events" { name = "provider-compatibility-events" }
resource "aws_sns_topic_subscription" "events" {
  topic_arn            = aws_sns_topic.events.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.events.arn
  raw_message_delivery = true
}
resource "aws_s3_bucket_notification" "config" {
  bucket = aws_s3_bucket.config.id
  topic {
    topic_arn     = aws_sns_topic.events.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "config/"
  }
  depends_on = [aws_sns_topic_subscription.events]
}
resource "aws_s3_object" "config" {
  bucket       = aws_s3_bucket.config.id
  key          = "config/app.txt"
  content      = var.content
  content_type = "text/plain"
  metadata     = { environment = var.environment }
  depends_on   = [aws_s3_bucket_versioning.config, aws_s3_bucket_notification.config]
}
resource "aws_dynamodb_table" "app" {
  name         = "provider-compatibility"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  attribute {
    name = "pk"
    type = "S"
  }
}
resource "aws_dynamodb_table_item" "config" {
  table_name = aws_dynamodb_table.app.name
  hash_key   = aws_dynamodb_table.app.hash_key
  item       = jsonencode({ pk = { S = "configuration" }, environment = { S = var.environment } })
}
resource "aws_ssm_parameter" "config" {
  name  = "/provider-compatibility/environment"
  type  = "String"
  value = var.environment
}
resource "aws_secretsmanager_secret" "config" {
  name                    = "provider-compatibility"
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "config" {
  secret_id     = aws_secretsmanager_secret.config.id
  secret_string = jsonencode({ content = var.content })
}
output "bucket" { value = aws_s3_bucket.config.id }
output "queue" { value = aws_sqs_queue.events.url }
output "topic" { value = aws_sns_topic.events.arn }
output "vpc" { value = aws_vpc.app.id }
output "template" { value = aws_launch_template.app.id }
output "template_version" { value = aws_launch_template.app.latest_version }
output "table" { value = aws_dynamodb_table.app.name }
output "secret" { value = aws_secretsmanager_secret.config.id }
output "parameter" { value = aws_ssm_parameter.config.name }
