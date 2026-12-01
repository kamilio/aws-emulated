terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "region" { default = "cn-north-1" }
variable "label" { default = "initial" }
variable "signing_spec" { default = "SM2" }
provider "aws" {
  region                      = var.region
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { kms = var.endpoint }
}
resource "aws_kms_key" "sm2" {
  for_each                 = toset(["SIGN_VERIFY", "ENCRYPT_DECRYPT", "KEY_AGREEMENT"])
  description              = "Local SM2 ${each.key} ${var.label}"
  key_usage                = each.key
  customer_master_key_spec = each.key == "SIGN_VERIFY" ? var.signing_spec : "SM2"
  deletion_window_in_days  = 7
  tags                     = { Stage = var.label }
}
resource "aws_kms_alias" "sm2" {
  for_each      = aws_kms_key.sm2
  name          = "alias/terraform-sm2-${each.key}"
  target_key_id = each.value.key_id
}
data "aws_kms_public_key" "sm2" {
  for_each = aws_kms_key.sm2
  key_id   = aws_kms_alias.sm2[each.key].arn
}
output "keys" {
  value = { for usage, key in aws_kms_key.sm2 : usage => {
    id         = key.key_id
    arn        = key.arn
    public_key = data.aws_kms_public_key.sm2[usage].public_key
    key_usage  = data.aws_kms_public_key.sm2[usage].key_usage
  } }
}
