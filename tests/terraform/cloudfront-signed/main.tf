terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "origin_port" { type = number }
variable "public_key" { type = string }
variable "replacement_key" { type = string }
variable "revision" { default = "one" }
variable "rotate" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { cloudfront = var.endpoint }
}
resource "aws_cloudfront_public_key" "primary" {
  name        = "application"
  encoded_key = var.public_key
  comment     = var.revision
}
resource "aws_cloudfront_public_key" "replacement" {
  name        = "replacement"
  encoded_key = var.replacement_key
  comment     = "replacement"
}
resource "aws_cloudfront_key_group" "application" {
  name    = "application-${var.revision}"
  items   = [var.rotate ? aws_cloudfront_public_key.replacement.id : aws_cloudfront_public_key.primary.id]
  comment = var.revision
}
resource "aws_cloudfront_distribution" "application" {
  enabled         = true
  comment         = var.revision
  is_ipv6_enabled = false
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
    trusted_key_groups     = [aws_cloudfront_key_group.application.id]
    forwarded_values {
      query_string = true
      cookies { forward = "none" }
    }
  }
  restrictions {
    geo_restriction { restriction_type = "none" }
  }
  viewer_certificate { cloudfront_default_certificate = true }
}
output "distribution" { value = aws_cloudfront_distribution.application.id }
output "key" { value = aws_cloudfront_public_key.primary.id }
output "replacement" { value = aws_cloudfront_public_key.replacement.id }
output "group" { value = aws_cloudfront_key_group.application.id }
