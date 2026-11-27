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
variable "content" {
  type    = string
  default = "Local development object"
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
    s3  = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}

resource "aws_s3_bucket" "app" {
  bucket        = "rust-terraform-s3"
  force_destroy = true
  tags          = { Name = "local application data" }
}
resource "aws_s3_bucket_versioning" "app" {
  bucket = aws_s3_bucket.app.id
  versioning_configuration {
    status     = var.versioning_status
    mfa_delete = "Disabled"
  }
}
resource "aws_s3_bucket_public_access_block" "app" {
  bucket                  = aws_s3_bucket.app.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_ownership_controls" "app" {
  bucket = aws_s3_bucket.app.id
  rule { object_ownership = "BucketOwnerEnforced" }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "app" {
  bucket = aws_s3_bucket.app.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_policy" "app" {
  bucket = aws_s3_bucket.app.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::000000000000:root" }
      Action    = ["s3:GetObject", "s3:PutObject"]
      Resource  = "${aws_s3_bucket.app.arn}/*"
    }]
  })
}
resource "aws_s3_object" "config" {
  bucket       = aws_s3_bucket.app.id
  key          = "configuration/app.json"
  content      = jsonencode({ message = var.content })
  content_type = "application/json"
  metadata     = { source = "terraform" }
  tags         = { Service = "app" }
  depends_on   = [aws_s3_bucket_versioning.app]
}
output "bucket" { value = aws_s3_bucket.app.id }
output "object_version" { value = aws_s3_object.config.version_id }

variable "versioning_status" { default = "Enabled" }
