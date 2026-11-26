terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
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
resource "aws_kms_key" "signing" {
  description              = "Local signing ${var.label}"
  key_usage                = "SIGN_VERIFY"
  customer_master_key_spec = var.key_spec
  deletion_window_in_days  = 7
  tags                     = { Stage = var.label }
}
resource "aws_kms_alias" "signing" {
  name          = "alias/terraform-signing"
  target_key_id = aws_kms_key.signing.key_id
}
data "aws_kms_public_key" "signing" {
  key_id = aws_kms_alias.signing.arn
}
output "key_id" { value = aws_kms_key.signing.key_id }
output "key_arn" { value = aws_kms_key.signing.arn }
output "public_key" { value = data.aws_kms_public_key.signing.public_key }
output "algorithms" { value = data.aws_kms_public_key.signing.signing_algorithms }
