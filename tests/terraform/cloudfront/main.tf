terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "origin_port" { type = number }
variable "revision" { default = "one" }
variable "managed" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { cloudfront = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_cloudfront_cache_policy" "app" {
  name        = "app-cache"
  comment     = var.revision
  min_ttl     = 0
  default_ttl = 0
  max_ttl     = 0
  parameters_in_cache_key_and_forwarded_to_origin {
    cookies_config { cookie_behavior = "none" }
    headers_config { header_behavior = "none" }
    query_strings_config { query_string_behavior = "none" }
  }
}
resource "aws_cloudfront_origin_request_policy" "app" {
  name    = "app-origin"
  comment = var.revision
  cookies_config { cookie_behavior = "all" }
  headers_config {
    header_behavior = "allExcept"
    headers { items = ["Host"] }
  }
  query_strings_config { query_string_behavior = "all" }
}
resource "aws_cloudfront_response_headers_policy" "app" {
  name    = "app-response"
  comment = var.revision
  custom_headers_config {
    items {
      header   = "X-Revision"
      value    = var.revision
      override = true
    }
  }
  security_headers_config {
    content_type_options { override = true }
  }
}
resource "aws_cloudfront_distribution" "app" {
  enabled             = true
  comment             = var.revision
  default_root_object = "index.html"
  aliases             = ["app.example.test"]
  origin {
    domain_name = "127.0.0.1"
    origin_id   = "app"
    custom_origin_config {
      http_port              = var.origin_port
      https_port             = 443
      origin_protocol_policy = "http-only"
      origin_ssl_protocols   = ["TLSv1.2"]
    }
  }
  default_cache_behavior {
    target_origin_id           = "app"
    viewer_protocol_policy     = "allow-all"
    allowed_methods            = ["GET", "HEAD", "OPTIONS", "PUT", "POST", "PATCH", "DELETE"]
    cached_methods             = ["GET", "HEAD"]
    cache_policy_id            = var.managed ? data.aws_cloudfront_cache_policy.managed.id : aws_cloudfront_cache_policy.app.id
    origin_request_policy_id   = var.managed ? data.aws_cloudfront_origin_request_policy.managed.id : aws_cloudfront_origin_request_policy.app.id
    response_headers_policy_id = var.managed ? data.aws_cloudfront_response_headers_policy.managed.id : aws_cloudfront_response_headers_policy.app.id
  }
  restrictions {
    geo_restriction { restriction_type = "none" }
  }
  viewer_certificate { cloudfront_default_certificate = true }
  tags = { Revision = var.revision }
}
data "aws_cloudfront_cache_policy" "selected" {
  name       = aws_cloudfront_cache_policy.app.name
  depends_on = [aws_cloudfront_cache_policy.app]
}
output "distribution_id" { value = aws_cloudfront_distribution.app.id }
output "domain" { value = aws_cloudfront_distribution.app.domain_name }
output "cache_id" { value = aws_cloudfront_cache_policy.app.id }
output "selected_cache_arn" { value = data.aws_cloudfront_cache_policy.selected.arn }
output "origin_id" { value = aws_cloudfront_origin_request_policy.app.id }
output "response_id" { value = aws_cloudfront_response_headers_policy.app.id }

data "aws_cloudfront_cache_policy" "managed" {
  name = "Managed-CachingOptimized"
}
data "aws_cloudfront_origin_request_policy" "managed" {
  name = "Managed-AllViewerExceptHostHeader"
}
data "aws_cloudfront_response_headers_policy" "managed" {
  name = "Managed-SecurityHeadersPolicy"
}
