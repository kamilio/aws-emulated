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
variable "value" {
  type    = string
  default = "development"
}
variable "billing_mode" {
  type    = string
  default = "PAY_PER_REQUEST"
}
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
  default_tags { tags = { Environment = "local" } }
}
resource "aws_dynamodb_table" "app" {
  name           = "rust-terraform-records"
  billing_mode   = var.billing_mode
  read_capacity  = var.billing_mode == "PROVISIONED" ? 5 : null
  write_capacity = var.billing_mode == "PROVISIONED" ? 8 : null
  hash_key       = "pk"
  range_key      = "sk"
  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "N"
  }
  tags = { Team = var.value }
}
resource "aws_dynamodb_table_item" "config" {
  table_name = aws_dynamodb_table.app.name
  hash_key   = aws_dynamodb_table.app.hash_key
  range_key  = aws_dynamodb_table.app.range_key
  item = jsonencode({
    pk      = { S = "configuration" }
    sk      = { N = "1" }
    value   = { S = var.value }
    enabled = { BOOL = true }
  })
}
data "aws_dynamodb_table" "app" {
  name = aws_dynamodb_table.app.name
}
output "table_arn" { value = data.aws_dynamodb_table.app.arn }
