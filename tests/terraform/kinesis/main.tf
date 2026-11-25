terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "retention" { default = 24 }
variable "shards" { default = 2 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    kinesis = var.endpoint
    sts     = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_kinesis_stream" "events" {
  name             = "terraform-events"
  shard_count      = var.shards
  retention_period = var.retention
  encryption_type  = "NONE"
  stream_mode_details { stream_mode = "PROVISIONED" }
  tags = { Environment = var.environment }
}
resource "aws_kinesis_stream" "ondemand" {
  name            = "terraform-ondemand"
  encryption_type = "NONE"
  stream_mode_details { stream_mode = "ON_DEMAND" }
}
data "aws_kinesis_stream" "events" { name = aws_kinesis_stream.events.name }
output "name" { value = aws_kinesis_stream.events.name }
output "arn" { value = data.aws_kinesis_stream.events.arn }
