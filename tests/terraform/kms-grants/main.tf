terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "tenant" { default = "initial" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { kms = var.endpoint }
}
resource "aws_kms_key" "grants" {
  description             = "Local application grants"
  deletion_window_in_days = 7
}
resource "aws_kms_grant" "revoke" {
  name               = "application-encryption"
  key_id             = aws_kms_key.grants.key_id
  grantee_principal  = "arn:aws:iam::000000000000:role/application"
  retiring_principal = "arn:aws:iam::000000000000:role/operator"
  operations         = ["Encrypt", "Decrypt", "GenerateDataKey"]
  constraints {
    encryption_context_subset = { tenant = var.tenant }
  }
}
resource "aws_kms_grant" "retire" {
  name               = "application-reader"
  key_id             = aws_kms_key.grants.arn
  grantee_principal  = "arn:aws:iam::000000000000:role/reader"
  retiring_principal = "arn:aws:iam::000000000000:role/operator"
  operations         = ["Decrypt"]
  retire_on_delete   = true
  constraints {
    encryption_context_equals = { tenant = var.tenant }
  }
}
output "key_id" { value = aws_kms_key.grants.key_id }
output "key_arn" { value = aws_kms_key.grants.arn }
output "revoke_id" { value = aws_kms_grant.revoke.grant_id }
output "retire_id" { value = aws_kms_grant.retire.grant_id }
