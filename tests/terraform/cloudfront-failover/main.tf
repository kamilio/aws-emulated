terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "s3_endpoint" { type = string }
variable "origin_port" { type = number }
variable "revision" { default = "one" }
variable "response_code" { default = 200 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    cloudfront = var.endpoint
    s3         = var.s3_endpoint
  }
}
resource "aws_s3_bucket" "pages" { bucket = "fallback-pages" }
resource "aws_s3_object" "page" {
  bucket       = aws_s3_bucket.pages.id
  key          = "errors/index.html"
  content      = "fallback ${var.revision}"
  content_type = "text/html"
}
resource "aws_cloudfront_origin_access_control" "pages" {
  name                              = "fallback-pages"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}
resource "aws_cloudfront_distribution" "application" {
  enabled = true
  comment = var.revision
  origin {
    origin_id           = "application"
    domain_name         = "127.0.0.1"
    connection_attempts = 1
    connection_timeout  = 1
    custom_origin_config {
      http_port              = var.origin_port
      https_port             = 443
      origin_protocol_policy = "http-only"
      origin_ssl_protocols   = ["TLSv1.2"]
      origin_read_timeout    = 1
    }
  }
  origin {
    origin_id                = "pages"
    domain_name              = aws_s3_bucket.pages.bucket_regional_domain_name
    origin_access_control_id = aws_cloudfront_origin_access_control.pages.id
  }
  origin_group {
    origin_id = "available"
    failover_criteria { status_codes = [404, 502, 503, 504] }
    member { origin_id = "application" }
    member { origin_id = "pages" }
  }
  default_cache_behavior {
    target_origin_id       = "available"
    viewer_protocol_policy = "allow-all"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    forwarded_values {
      query_string = false
      cookies { forward = "none" }
    }
  }
  custom_error_response {
    error_code            = 404
    response_code         = var.response_code
    response_page_path    = "/errors/index.html"
    error_caching_min_ttl = 0
  }
  restrictions {
    geo_restriction { restriction_type = "none" }
  }
  viewer_certificate { cloudfront_default_certificate = true }
}
resource "aws_s3_bucket_policy" "pages" {
  bucket = aws_s3_bucket.pages.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "cloudfront.amazonaws.com" }
      Action    = "s3:GetObject"
      Resource  = "${aws_s3_bucket.pages.arn}/*"
      Condition = { StringEquals = { "AWS:SourceArn" = aws_cloudfront_distribution.application.arn } }
    }]
  })
}
output "distribution" { value = aws_cloudfront_distribution.application.id }
output "oac" { value = aws_cloudfront_origin_access_control.pages.id }
output "bucket" { value = aws_s3_bucket.pages.id }
