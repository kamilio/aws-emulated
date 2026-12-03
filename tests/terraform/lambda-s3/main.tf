terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "value" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3     = lookup(var.service_endpoints, "s3", var.endpoint)
    kms    = lookup(var.service_endpoints, "kms", var.endpoint)
    lambda = lookup(var.service_endpoints, "lambda", var.endpoint)
    sts    = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_kms_key" "deployment" {
  description = "Local Lambda deployment source encryption"
}
resource "aws_s3_bucket" "deployment" {
  bucket        = "rust-terraform-lambda-source"
  force_destroy = true
}
resource "aws_s3_bucket_versioning" "deployment" {
  bucket = aws_s3_bucket.deployment.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_object" "deployment" {
  bucket                 = aws_s3_bucket.deployment.id
  key                    = "releases/function.zip"
  source                 = "function.zip"
  source_hash            = filebase64sha256("function.zip")
  server_side_encryption = "aws:kms"
  kms_key_id             = aws_kms_key.deployment.arn
  depends_on             = [aws_s3_bucket_versioning.deployment]
}
resource "aws_lambda_function" "app" {
  function_name     = "rust-terraform-function"
  role              = "arn:aws:iam::000000000000:role/lambda-role"
  runtime           = "python3.11"
  handler           = "app.handler"
  s3_bucket         = aws_s3_object.deployment.bucket
  s3_key            = aws_s3_object.deployment.key
  s3_object_version = aws_s3_object.deployment.version_id
  source_code_hash  = filebase64sha256("function.zip")
  publish           = true
  description       = var.value
  timeout           = 10
  memory_size       = 256
  environment { variables = { GREETING = var.value } }
  tags = { Team = var.value }
}
output "function_name" { value = aws_lambda_function.app.function_name }
output "version" { value = aws_lambda_function.app.version }
output "bucket" { value = aws_s3_bucket.deployment.id }
output "object_version" { value = aws_s3_object.deployment.version_id }
