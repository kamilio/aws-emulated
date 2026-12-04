terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "canned" { default = "log-delivery-write" }
variable "permission" { default = "FULL_CONTROL" }
variable "ownership" { default = "BucketOwnerPreferred" }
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
data "aws_canonical_user_id" "current" {}
resource "aws_s3_bucket" "canned" { bucket = "canned-log-acl" }
resource "aws_s3_bucket" "explicit" { bucket = "explicit-log-acl" }
resource "aws_s3_bucket_ownership_controls" "canned" {
  bucket = aws_s3_bucket.canned.id
  rule { object_ownership = var.ownership }
}
resource "aws_s3_bucket_ownership_controls" "explicit" {
  bucket = aws_s3_bucket.explicit.id
  rule { object_ownership = var.ownership }
}
resource "aws_s3_bucket_acl" "canned" {
  bucket     = aws_s3_bucket.canned.id
  acl        = var.canned
  depends_on = [aws_s3_bucket_ownership_controls.canned]
}
resource "aws_s3_bucket_acl" "explicit" {
  bucket = aws_s3_bucket.explicit.id
  access_control_policy {
    owner { id = data.aws_canonical_user_id.current.id }
    grant {
      grantee {
        type = "CanonicalUser"
        id   = data.aws_canonical_user_id.current.id
      }
      permission = "FULL_CONTROL"
    }
    grant {
      grantee {
        type = "CanonicalUser"
        id   = "c4c1ede66af53448b93c283ce9448c4ba468c9432aa01d700d3878632f77d2d0"
      }
      permission = var.permission
    }
  }
  depends_on = [aws_s3_bucket_ownership_controls.explicit]
}
output "canned_bucket" { value = aws_s3_bucket.canned.id }
output "explicit_bucket" { value = aws_s3_bucket.explicit.id }

variable "object_acl" { default = "public-read" }
resource "aws_s3_object" "application" {
  bucket     = aws_s3_bucket.canned.id
  key        = "application.txt"
  content    = "persistent application data"
  acl        = var.object_acl
  depends_on = [aws_s3_bucket_ownership_controls.canned]
}
