terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "s3_endpoint" { type = string }
variable "prefix" { default = "access/" }
variable "cookies" { default = false }
variable "logging" { default = true }
variable "origin_port" { type = number }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    cloudfront     = var.endpoint
    s3             = var.s3_endpoint
  }
}
resource "aws_s3_bucket" "logs" {
  bucket        = "terraform-cloudfront-access"
  force_destroy = true
}
resource "aws_s3_bucket_ownership_controls" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule { object_ownership = "BucketOwnerPreferred" }
}
resource "aws_cloudfront_distribution" "application" {
  depends_on = [aws_s3_bucket_ownership_controls.logs]
  dynamic "logging_config" {
    for_each = var.logging ? [1] : []
    content {
      bucket          = aws_s3_bucket.logs.bucket_domain_name
      prefix          = var.prefix
      include_cookies = var.cookies
    }
  }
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
output "distribution" { value = aws_cloudfront_distribution.application.id }
output "bucket" { value = aws_s3_bucket.logs.id }
