terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "storage_class" { default = "GLACIER" }
variable "revision" { default = "one" }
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
  bucket        = "terraform-storage-class"
  force_destroy = true
}
resource "aws_s3_bucket_versioning" "app" {
  bucket = aws_s3_bucket.app.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_object" "app" {
  bucket        = aws_s3_bucket.app.id
  key           = "application.txt"
  content       = "persistent storage-class data"
  storage_class = var.storage_class
  tags          = { Revision = var.revision }
  depends_on    = [aws_s3_bucket_versioning.app]
}
