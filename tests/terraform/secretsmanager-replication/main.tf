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
variable "password" {
  type      = string
  default   = "local-development-password"
  sensitive = true
}
variable "enable_kms" {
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
  endpoints {
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_kms_key" "app" {
  count                   = var.enable_kms ? 1 : 0
  description             = "Local secret encryption"
  deletion_window_in_days = 7
}
resource "aws_secretsmanager_secret" "app" {
  dynamic "replica" {
    for_each = var.replica_regions
    content {
      region     = replica.value
      kms_key_id = var.enable_kms && replica.value == "eu-west-1" ? aws_kms_key.replica[0].arn : null
    }
  }
  kms_key_id              = var.enable_kms ? aws_kms_key.app[0].arn : null
  name                    = "rust-terraform-app-secret"
  description             = "Local application credentials"
  recovery_window_in_days = 0
  tags                    = { Service = "app" }
}
resource "aws_secretsmanager_secret_version" "app" {
  secret_id      = aws_secretsmanager_secret.app.id
  secret_string  = jsonencode({ username = "local", password = var.password })
  version_stages = ["AWSCURRENT"]
}
resource "aws_secretsmanager_secret_policy" "app" {
  secret_arn = aws_secretsmanager_secret.app.arn
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::000000000000:root" }
      Action    = "secretsmanager:GetSecretValue"
      Resource  = "*"
    }]
  })
}
data "aws_secretsmanager_secret_version" "app" {
  secret_id  = aws_secretsmanager_secret.app.id
  depends_on = [aws_secretsmanager_secret_version.app]
}
output "secret_arn" { value = aws_secretsmanager_secret.app.arn }
output "version_id" { value = data.aws_secretsmanager_secret_version.app.version_id }

variable "replica_regions" {
  type    = set(string)
  default = ["eu-west-1"]
}
provider "aws" {
  alias                       = "replica"
  region                      = "eu-west-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_kms_key" "replica" {
  provider                = aws.replica
  count                   = var.enable_kms ? 1 : 0
  description             = "Replica encryption"
  deletion_window_in_days = 7
}
output "replica_status" { value = aws_secretsmanager_secret.app.replica }
