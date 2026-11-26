terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}

variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "retention_days" { default = 30 }
variable "content" { default = "configuration-v1" }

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
  default_tags { tags = { ManagedBy = "Terraform" } }
}

module "bucket" {
  source  = "terraform-aws-modules/s3-bucket/aws"
  version = "5.18.0"

  bucket                   = "local-production-module"
  force_destroy            = true
  control_object_ownership = true
  object_ownership         = "BucketOwnerEnforced"
  versioning               = { enabled = true }
  server_side_encryption_configuration = {
    rule = { apply_server_side_encryption_by_default = { sse_algorithm = "AES256" } }
  }
  cors_rule = [{
    allowed_methods = ["GET", "PUT"]
    allowed_origins = ["http://localhost:3000"]
    allowed_headers = ["*"]
    expose_headers  = ["ETag"]
    max_age_seconds = 300
  }]
  lifecycle_rule = [{
    id                            = "application-logs"
    enabled                       = true
    filter                        = { prefix = "logs/" }
    expiration                    = { days = var.retention_days }
    noncurrent_version_expiration = { days = var.retention_days }
  }]
  tags = { Environment = var.environment }
}

resource "aws_s3_object" "config" {
  bucket       = module.bucket.s3_bucket_id
  key          = "config/app.txt"
  content      = var.content
  content_type = "text/plain"
  metadata     = { environment = var.environment }
  depends_on   = [module.bucket]
}

output "bucket" { value = module.bucket.s3_bucket_id }
output "version" { value = aws_s3_object.config.version_id }
