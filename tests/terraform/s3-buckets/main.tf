terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "name" { type = string }
variable "maximum" { default = 1 }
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
resource "aws_s3_bucket" "selected" {
  for_each = toset(["a", "b", "c"])
  bucket   = "catalog-${var.name}-${each.key}"
}
resource "aws_s3_bucket" "other" {
  bucket = "other-${var.name}"
}
data "aws_s3_buckets" "east" {
  prefix        = "catalog-${var.name}-"
  bucket_region = "us-east-1"
  depends_on    = [aws_s3_bucket.selected]
}
data "aws_s3_buckets" "limited" {
  prefix        = "catalog-${var.name}-"
  bucket_region = "us-east-1"
  max_buckets   = var.maximum
  depends_on    = [aws_s3_bucket.selected]
}
data "aws_s3_buckets" "west" {
  region        = "us-west-2"
  prefix        = "catalog-${var.name}-"
  bucket_region = "us-west-2"
}
output "east" { value = data.aws_s3_buckets.east.buckets }
output "limited" { value = data.aws_s3_buckets.limited.buckets }
output "west" { value = data.aws_s3_buckets.west.buckets }
