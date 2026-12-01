terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
variable "enabled" { default = true }
variable "valid_to" { default = null }
variable "material" {
  type      = string
  sensitive = true
}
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
resource "aws_kms_external_key" "imported" {
  description             = "Imported material ${var.label}"
  key_material_base64     = var.material
  deletion_window_in_days = 7
  enabled                 = var.enabled
  valid_to                = var.valid_to
  tags                    = { Stage = var.label }
}
resource "aws_kms_external_key" "pending" {
  description             = "Import later"
  deletion_window_in_days = 7
}
resource "aws_kms_alias" "imported" {
  name          = "alias/terraform-import"
  target_key_id = aws_kms_external_key.imported.id
}
output "key_id" { value = aws_kms_external_key.imported.id }
output "key_arn" { value = aws_kms_external_key.imported.arn }
output "pending_id" { value = aws_kms_external_key.pending.id }
output "expiration" { value = aws_kms_external_key.imported.expiration_model }
output "pending_state" { value = aws_kms_external_key.pending.key_state }
