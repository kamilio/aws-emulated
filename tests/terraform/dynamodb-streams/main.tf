terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "enabled" { default = true }
variable "view" { default = "NEW_AND_OLD_IMAGES" }
variable "value" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    dynamodb = var.endpoint
    sts      = var.endpoint
  }
}
resource "aws_dynamodb_table" "app" {
  name             = "rust-terraform-stream-table"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "pk"
  stream_enabled   = var.enabled
  stream_view_type = var.enabled ? var.view : null
  attribute {
    name = "pk"
    type = "S"
  }
  tags = { Environment = var.value }
}
resource "aws_dynamodb_table_item" "config" {
  table_name = aws_dynamodb_table.app.name
  hash_key   = aws_dynamodb_table.app.hash_key
  item       = jsonencode({ pk = { S = "configuration" }, value = { S = var.value } })
}
data "aws_dynamodb_table" "app" { name = aws_dynamodb_table.app.name }
output "table" { value = aws_dynamodb_table.app.name }
output "stream" { value = data.aws_dynamodb_table.app.stream_arn }
output "label" { value = data.aws_dynamodb_table.app.stream_label }
