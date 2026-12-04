terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "logs_endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "updated" { default = false }
variable "replace_resources" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cloudwatchlogs = var.logs_endpoint
    sts            = var.sts_endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cloudwatch_log_group" "target" {
  name = "/aws/events/delivery-fixture"
}
resource "aws_cloudwatch_log_delivery_source" "source" {
  name         = "delivery-fixture"
  resource_arn = "arn:aws:events:us-east-1:000000000000:event-bus/orders"
  log_type     = var.replace_resources ? "TRACE_LOGS" : "ERROR_LOGS"
  tags         = { Environment = var.updated ? "updated" : "initial" }
}
resource "aws_cloudwatch_log_delivery_destination" "target" {
  name          = "delivery-fixture"
  output_format = var.replace_resources ? "plain" : "json"
  delivery_destination_configuration {
    destination_resource_arn = aws_cloudwatch_log_group.target.arn
  }
  tags = { Environment = var.updated ? "updated" : "initial" }
}
resource "aws_cloudwatch_log_delivery" "connection" {
  delivery_source_name     = aws_cloudwatch_log_delivery_source.source.name
  delivery_destination_arn = aws_cloudwatch_log_delivery_destination.target.arn
  field_delimiter          = var.updated ? "|" : ","
  record_fields            = var.updated ? ["resource_arn", "message_timestamp_ms", "details"] : ["resource_arn", "message_timestamp_ms"]
  s3_delivery_configuration {
    enable_hive_compatible_path = var.updated
    suffix_path                 = var.updated ? "updated/{yyyy}/" : "initial/{yyyy}/"
  }
  tags = { Environment = var.updated ? "updated" : "initial" }
}
output "delivery" { value = aws_cloudwatch_log_delivery.connection }
output "source" { value = aws_cloudwatch_log_delivery_source.source }
output "destination" { value = aws_cloudwatch_log_delivery_destination.target }
