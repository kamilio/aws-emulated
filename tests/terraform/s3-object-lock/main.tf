terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "retain_until" { type = string }
variable "days" { default = 2 }
variable "hold" { default = "ON" }
variable "content" { default = "Protected Terraform object" }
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
resource "aws_s3_bucket" "archive" {
  bucket              = "rust-terraform-object-lock"
  object_lock_enabled = true
  force_destroy       = true
}
resource "aws_s3_bucket_object_lock_configuration" "archive" {
  bucket                = aws_s3_bucket.archive.id
  expected_bucket_owner = "000000000000"
  rule {
    default_retention {
      mode = "GOVERNANCE"
      days = var.days
    }
  }
}
resource "aws_s3_object" "document" {
  bucket                        = aws_s3_bucket.archive.id
  key                           = "document"
  content                       = var.content
  content_type                  = "text/plain"
  object_lock_mode              = "GOVERNANCE"
  object_lock_retain_until_date = var.retain_until
  object_lock_legal_hold_status = var.hold
  force_destroy                 = true
  depends_on                    = [aws_s3_bucket_object_lock_configuration.archive]
}
output "bucket" { value = aws_s3_bucket.archive.id }
output "version" { value = aws_s3_object.document.version_id }
