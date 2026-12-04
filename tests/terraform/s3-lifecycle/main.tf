terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "days" { default = 1 }
variable "prefix" { default = "expire/" }
variable "storage_class" { default = "STANDARD_IA" }
variable "status" { default = "Enabled" }
variable "minimum_size" { default = "all_storage_classes_128K" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3 = var.endpoint
  }
}
resource "aws_s3_bucket" "app" {
  bucket        = "rust-terraform-lifecycle"
  force_destroy = true
}
resource "aws_s3_bucket_versioning" "app" {
  bucket = aws_s3_bucket.app.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_lifecycle_configuration" "app" {
  bucket                                 = aws_s3_bucket.app.id
  transition_default_minimum_object_size = var.minimum_size
  rule {
    id     = "expire-current"
    status = var.status
    filter {
      and {
        prefix                   = var.prefix
        tags                     = { kind = "temporary" }
        object_size_greater_than = 1
        object_size_less_than    = 100
      }
    }
    expiration { days = var.days }
  }
  rule {
    id     = "old-versions"
    status = var.status
    filter { prefix = "versions/" }
    noncurrent_version_expiration {
      noncurrent_days           = var.days
      newer_noncurrent_versions = 1
    }
  }
  rule {
    id     = "orphan-markers"
    status = var.status
    filter { prefix = "markers/" }
    expiration { expired_object_delete_marker = true }
  }
  rule {
    id     = "unfinished"
    status = var.status
    filter { prefix = "uploads/" }
    abort_incomplete_multipart_upload { days_after_initiation = var.days }
  }
  rule {
    id     = "archive-versions"
    status = var.status
    filter {
      and {
        prefix                   = "archive/"
        object_size_greater_than = 0
      }
    }
    transition {
      days          = var.days
      storage_class = var.storage_class
    }
    noncurrent_version_transition {
      noncurrent_days           = var.days
      newer_noncurrent_versions = 1
      storage_class             = var.storage_class
    }
  }
  depends_on = [aws_s3_bucket_versioning.app]
}
resource "aws_s3_object" "config" {
  bucket  = aws_s3_bucket.app.id
  key     = "configuration/settings.json"
  content = jsonencode({ days = var.days })
}
output "bucket" { value = aws_s3_bucket.app.id }
