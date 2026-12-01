terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
variable "key_spec" { default = "RSA_2048" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { kms = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_kms_key" "encryption" {
  description              = "Local RSA encryption ${var.label}"
  key_usage                = "ENCRYPT_DECRYPT"
  customer_master_key_spec = var.key_spec
  deletion_window_in_days  = 7
  tags                     = { Stage = var.label }
}
resource "aws_kms_alias" "encryption" {
  name          = "alias/terraform-rsa-encryption"
  target_key_id = aws_kms_key.encryption.key_id
}
data "aws_kms_public_key" "encryption" {
  key_id = aws_kms_alias.encryption.arn
}
output "key_id" { value = aws_kms_key.encryption.key_id }
output "key_arn" { value = aws_kms_key.encryption.arn }
output "key_usage" { value = data.aws_kms_public_key.encryption.key_usage }
output "public_key" { value = data.aws_kms_public_key.encryption.public_key }
output "algorithms" { value = data.aws_kms_public_key.encryption.encryption_algorithms }
