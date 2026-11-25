terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "enabled" { default = true }
variable "attribute" { default = "expires" }
variable "configured" { default = true }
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
  name             = "rust-terraform-ttl-table"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "pk"
  stream_enabled   = true
  stream_view_type = "OLD_IMAGE"
  attribute {
    name = "pk"
    type = "S"
  }
  dynamic "ttl" {
    for_each = var.configured ? [1] : []
    content {
      enabled        = var.enabled
      attribute_name = var.attribute
    }
  }
}
resource "aws_dynamodb_table_item" "config" {
  table_name = aws_dynamodb_table.app.name
  hash_key   = aws_dynamodb_table.app.hash_key
  item       = jsonencode({ pk = { S = "configuration" }, (var.attribute) = { N = "4102444800" } })
}
data "aws_dynamodb_table" "app" { name = aws_dynamodb_table.app.name }
output "table" { value = aws_dynamodb_table.app.name }
output "stream" { value = aws_dynamodb_table.app.stream_arn }
output "ttl" { value = data.aws_dynamodb_table.app.ttl }
