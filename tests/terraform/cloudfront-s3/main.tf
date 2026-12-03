terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "revision" { default = "one" }
variable "payload" { default = "bG9jYWwAYnl0ZXM=" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    cloudfront = var.endpoints.cloudfront
    s3         = var.endpoints.s3
    kms        = var.endpoints.kms
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_kms_key" "objects" {
  description             = var.revision
  deletion_window_in_days = 7
}
resource "aws_s3_bucket" "assets" {
  bucket        = "terraform-cloudfront-assets"
  force_destroy = true
  tags          = { Revision = var.revision }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "assets" {
  bucket = aws_s3_bucket.assets.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.objects.arn
    }
  }
}
resource "aws_s3_bucket_public_access_block" "assets" {
  bucket                  = aws_s3_bucket.assets.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_object" "assets" {
  for_each               = toset(["index.html", "legacy/index.html"])
  bucket                 = aws_s3_bucket.assets.id
  key                    = each.value
  content_base64         = var.payload
  content_type           = "application/octet-stream"
  server_side_encryption = each.value == "index.html" ? "aws:kms" : "AES256"
  depends_on             = [aws_s3_bucket_server_side_encryption_configuration.assets]
}
resource "aws_cloudfront_origin_access_control" "assets" {
  name                              = "local-assets"
  description                       = var.revision
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}
resource "aws_cloudfront_origin_access_identity" "legacy" {
  comment = var.revision
}
resource "aws_cloudfront_distribution" "assets" {
  enabled             = true
  comment             = var.revision
  default_root_object = "index.html"
  origin {
    domain_name              = aws_s3_bucket.assets.bucket_regional_domain_name
    origin_id                = "assets"
    origin_access_control_id = aws_cloudfront_origin_access_control.assets.id
  }
  origin {
    domain_name = aws_s3_bucket.assets.bucket_regional_domain_name
    origin_id   = "legacy"
    s3_origin_config { origin_access_identity = aws_cloudfront_origin_access_identity.legacy.cloudfront_access_identity_path }
  }
  default_cache_behavior {
    target_origin_id       = "assets"
    viewer_protocol_policy = "allow-all"
    allowed_methods        = ["GET", "HEAD", "OPTIONS"]
    cached_methods         = ["GET", "HEAD"]
    forwarded_values {
      query_string = true
      cookies { forward = "none" }
    }
  }
  ordered_cache_behavior {
    path_pattern           = "/legacy/*"
    target_origin_id       = "legacy"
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
  tags = { Revision = var.revision }
}
resource "aws_s3_bucket_policy" "assets" {
  bucket = aws_s3_bucket.assets.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "cloudfront.amazonaws.com" }
        Action    = "s3:GetObject"
        Resource  = "${aws_s3_bucket.assets.arn}/*"
        Condition = { StringEquals = { "AWS:SourceArn" = aws_cloudfront_distribution.assets.arn } }
      },
      {
        Effect    = "Allow"
        Principal = { AWS = aws_cloudfront_origin_access_identity.legacy.iam_arn }
        Action    = "s3:GetObject"
        Resource  = "${aws_s3_bucket.assets.arn}/legacy/*"
      }
    ]
  })
}
output "distribution_id" { value = aws_cloudfront_distribution.assets.id }
output "control_id" { value = aws_cloudfront_origin_access_control.assets.id }
output "identity_id" { value = aws_cloudfront_origin_access_identity.legacy.id }
output "canonical_user" { value = aws_cloudfront_origin_access_identity.legacy.s3_canonical_user_id }
output "bucket" { value = aws_s3_bucket.assets.id }
output "key" { value = aws_kms_key.objects.key_id }
