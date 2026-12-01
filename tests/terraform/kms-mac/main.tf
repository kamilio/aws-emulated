terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
variable "key_spec" { default = "HMAC_256" }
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
resource "aws_kms_key" "mac" {
  description              = "Local MAC ${var.label}"
  key_usage                = "GENERATE_VERIFY_MAC"
  customer_master_key_spec = var.key_spec
  deletion_window_in_days  = 7
  tags                     = { Stage = var.label }
}
resource "aws_kms_alias" "mac" {
  name          = "alias/terraform-mac"
  target_key_id = aws_kms_key.mac.key_id
}
data "aws_kms_key" "mac" {
  key_id = aws_kms_alias.mac.arn
}
output "key_id" { value = aws_kms_key.mac.key_id }
output "key_arn" { value = data.aws_kms_key.mac.arn }
output "key_usage" { value = data.aws_kms_key.mac.key_usage }
output "key_spec" { value = data.aws_kms_key.mac.customer_master_key_spec }
