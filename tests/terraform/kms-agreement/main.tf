terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
variable "key_spec" { default = "ECC_NIST_P256" }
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
resource "aws_kms_key" "agreement" {
  description              = "Local agreement ${var.label}"
  key_usage                = "KEY_AGREEMENT"
  customer_master_key_spec = var.key_spec
  deletion_window_in_days  = 7
  tags                     = { Stage = var.label }
}
resource "aws_kms_alias" "agreement" {
  name          = "alias/terraform-agreement"
  target_key_id = aws_kms_key.agreement.key_id
}
data "aws_kms_public_key" "agreement" {
  key_id = aws_kms_alias.agreement.arn
}
output "key_id" { value = aws_kms_key.agreement.key_id }
output "key_arn" { value = aws_kms_key.agreement.arn }
output "public_key" { value = data.aws_kms_public_key.agreement.public_key }
output "key_usage" { value = data.aws_kms_public_key.agreement.key_usage }
