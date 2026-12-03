terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "certificate" { default = "acm" }
variable "origin_port" { type = number }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudfront = lookup(var.service_endpoints, "cloudfront", var.endpoint)
    acm        = lookup(var.service_endpoints, "acm", var.endpoint)
    iam        = lookup(var.service_endpoints, "iam", var.endpoint)
  }
}
resource "aws_acm_certificate" "app" {
  private_key       = file("${path.module}/key.pem")
  certificate_body  = file("${path.module}/cert.pem")
  certificate_chain = file("${path.module}/chain.pem")
  tags              = { Revision = var.revision }
}
resource "aws_iam_server_certificate" "app" {
  name              = "cloudfront-app"
  path              = "/cloudfront/"
  private_key       = file("${path.module}/key.pem")
  certificate_body  = file("${path.module}/cert.pem")
  certificate_chain = file("${path.module}/chain.pem")
}
resource "aws_cloudfront_distribution" "app" {
  enabled = true
  comment = var.revision
  aliases = var.certificate == "default" ? [] : ["app.local"]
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
    target_origin_id       = "app"
    viewer_protocol_policy = "redirect-to-https"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    forwarded_values {
      query_string = true
      cookies { forward = "none" }
    }
  }
  restrictions {
    geo_restriction { restriction_type = "none" }
  }
  viewer_certificate {
    acm_certificate_arn            = var.certificate == "acm" ? aws_acm_certificate.app.arn : null
    iam_certificate_id             = var.certificate == "iam" ? aws_iam_server_certificate.app.id : null
    cloudfront_default_certificate = var.certificate == "default"
    ssl_support_method             = var.certificate == "default" ? null : "sni-only"
    minimum_protocol_version       = var.certificate == "default" ? "TLSv1" : "TLSv1.2_2021"
  }
  tags = { Revision = var.revision }
}
output "distribution_id" { value = aws_cloudfront_distribution.app.id }
output "distribution_arn" { value = aws_cloudfront_distribution.app.arn }
output "acm_arn" { value = aws_acm_certificate.app.arn }
output "iam_id" { value = aws_iam_server_certificate.app.id }
