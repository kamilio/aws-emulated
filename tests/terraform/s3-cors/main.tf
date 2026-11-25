terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "origin" { default = "http://localhost:3000" }
variable "max_age" { default = 300 }
variable "expose" {
  type    = list(string)
  default = ["ETag"]
}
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
resource "aws_s3_bucket" "app" {
  bucket        = "rust-terraform-cors"
  force_destroy = true
}
resource "aws_s3_bucket_cors_configuration" "app" {
  bucket                = aws_s3_bucket.app.id
  expected_bucket_owner = "000000000000"
  cors_rule {
    id              = "browser"
    allowed_methods = ["GET", "PUT", "HEAD"]
    allowed_origins = [var.origin]
    allowed_headers = ["content-type", "x-amz-*"]
    expose_headers  = var.expose
    max_age_seconds = var.max_age
  }
}
resource "aws_s3_object" "app" {
  bucket       = aws_s3_bucket.app.id
  key          = "application.txt"
  content      = "browser development"
  content_type = "text/plain"
}
output "bucket" { value = aws_s3_bucket.app.id }
