terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "content" {
  type    = string
  default = "Local encrypted application data"
}
variable "managed_key" {
  type    = bool
  default = false
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3  = lookup(var.service_endpoints, "s3", var.endpoint)
    kms = lookup(var.service_endpoints, "kms", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_kms_key" "app" {
  description             = "Local S3 encryption key"
  deletion_window_in_days = 7
}
resource "aws_s3_bucket" "app" {
  bucket        = "rust-terraform-s3-kms"
  force_destroy = true
}
resource "aws_s3_bucket_versioning" "app" {
  bucket = aws_s3_bucket.app.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "app" {
  bucket = aws_s3_bucket.app.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = var.managed_key ? null : aws_kms_key.app.arn
    }
    bucket_key_enabled = true
  }
}
resource "aws_s3_object" "default" {
  bucket     = aws_s3_bucket.app.id
  key        = "default.txt"
  content    = var.content
  depends_on = [aws_s3_bucket_server_side_encryption_configuration.app, aws_s3_bucket_versioning.app]
}
resource "aws_s3_object" "explicit" {
  bucket                 = aws_s3_bucket.app.id
  key                    = "explicit.txt"
  content                = var.content
  server_side_encryption = "aws:kms"
  kms_key_id             = var.managed_key ? null : aws_kms_key.app.arn
  bucket_key_enabled     = true
  depends_on             = [aws_s3_bucket_versioning.app]
}
output "bucket" { value = aws_s3_bucket.app.id }
output "key_arn" { value = aws_kms_key.app.arn }
