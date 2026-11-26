terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "content" { default = "Local Terraform website" }
variable "index" { default = "index.html" }
variable "destination" { default = "docs/" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints { s3 = var.endpoint }
}
resource "aws_s3_bucket" "site" {
  bucket        = "rust-terraform-website"
  force_destroy = true
}
resource "aws_s3_bucket_public_access_block" "site" {
  bucket                  = aws_s3_bucket.site.id
  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = false
  restrict_public_buckets = false
}
resource "aws_s3_bucket_policy" "site" {
  bucket = aws_s3_bucket.site.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = "*"
      Action    = "s3:GetObject"
      Resource  = "${aws_s3_bucket.site.arn}/*"
    }]
  })
  depends_on = [aws_s3_bucket_public_access_block.site]
}
resource "aws_s3_bucket_website_configuration" "site" {
  bucket                = aws_s3_bucket.site.id
  expected_bucket_owner = "000000000000"
  index_document { suffix = var.index }
  error_document { key = "error.html" }
  routing_rule {
    condition { key_prefix_equals = "old/" }
    redirect {
      replace_key_prefix_with = var.destination
      http_redirect_code      = "307"
    }
  }
}
resource "aws_s3_object" "index" {
  bucket       = aws_s3_bucket.site.id
  key          = var.index
  content      = var.content
  content_type = "text/html"
}
resource "aws_s3_object" "error" {
  bucket       = aws_s3_bucket.site.id
  key          = "error.html"
  content      = "Terraform error page"
  content_type = "text/html"
}
resource "aws_s3_object" "redirect" {
  bucket           = aws_s3_bucket.site.id
  key              = "redirect"
  content          = "Redirect placeholder"
  website_redirect = "/${var.destination}"
}
output "bucket" { value = aws_s3_bucket.site.id }
output "website" { value = aws_s3_bucket_website_configuration.site.website_endpoint }
