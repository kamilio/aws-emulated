terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "logs_endpoint" { type = string }
variable "origin_port" { type = number }
variable "revision" { default = "one" }
variable "retention" { default = 7 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudfront     = var.endpoint
    cloudwatchlogs = var.logs_endpoint
  }
}
resource "aws_cloudfront_distribution" "application" {
  enabled = true
  comment = var.revision
  origin {
    origin_id   = "application"
    domain_name = "127.0.0.1"
    custom_origin_config {
      http_port              = var.origin_port
      https_port             = 443
      origin_protocol_policy = "http-only"
      origin_ssl_protocols   = ["TLSv1.2"]
    }
  }
  default_cache_behavior {
    target_origin_id       = "application"
    viewer_protocol_policy = "allow-all"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    forwarded_values {
      query_string = false
      cookies { forward = "none" }
    }
  }
  restrictions {
    geo_restriction { restriction_type = "none" }
  }
  viewer_certificate { cloudfront_default_certificate = true }
}
resource "aws_cloudwatch_log_group" "access" {
  name              = "/aws/cloudfront/${aws_cloudfront_distribution.application.id}"
  retention_in_days = var.retention
  tags              = { Revision = var.revision }
}
output "distribution" { value = aws_cloudfront_distribution.application.id }
output "group" { value = aws_cloudwatch_log_group.access.name }
