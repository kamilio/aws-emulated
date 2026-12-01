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
variable "description" {
  type    = string
  default = "Local application encryption key"
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    kms = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_kms_key" "app" {
  multi_region            = true
  description             = var.description
  enable_key_rotation     = true
  rotation_period_in_days = 180
  deletion_window_in_days = 7
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "LocalKeyOwner"
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::000000000000:root" }
      Action    = "kms:*"
      Resource  = "*"
    }]
  })
  tags = { Service = "storage" }
}
resource "aws_kms_alias" "app" {
  name          = "alias/terraform-local-app"
  target_key_id = aws_kms_key.app.key_id
}
output "key_id" { value = aws_kms_key.app.key_id }
output "key_arn" { value = aws_kms_key.app.arn }

provider "aws" {
  alias                       = "replica"
  region                      = "eu-west-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    kms = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
variable "replica_enabled" {
  type    = bool
  default = true
}
resource "aws_kms_replica_key" "replica" {
  provider                = aws.replica
  primary_key_arn         = aws_kms_key.app.arn
  description             = "${var.description} replica"
  enabled                 = var.replica_enabled
  deletion_window_in_days = 7
  tags                    = { Service = "storage-replica" }
}
resource "aws_kms_alias" "replica" {
  provider      = aws.replica
  name          = aws_kms_alias.app.name
  target_key_id = aws_kms_replica_key.replica.key_id
}
data "aws_kms_key" "replica" {
  provider = aws.replica
  key_id   = aws_kms_alias.replica.name
}
output "replica_id" { value = aws_kms_replica_key.replica.key_id }
output "replica_arn" { value = data.aws_kms_key.replica.arn }
