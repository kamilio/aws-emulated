terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "enabled" { default = true }
variable "days" { default = 7 }
variable "restore" { default = false }
variable "restore_time" { default = "" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { dynamodb = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_dynamodb_table" "source" {
  name         = "terraform-pitr-source"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  attribute {
    name = "pk"
    type = "S"
  }
  point_in_time_recovery {
    enabled                 = var.enabled
    recovery_period_in_days = var.days
  }
  tags = { Role = "source" }
}
resource "aws_dynamodb_table" "restored" {
  for_each                 = var.restore ? toset(["historic", "latest"]) : toset([])
  name                     = "terraform-pitr-${each.key}"
  billing_mode             = "PAY_PER_REQUEST"
  hash_key                 = "pk"
  restore_source_name      = each.key == "latest" ? aws_dynamodb_table.source.name : null
  restore_source_table_arn = each.key == "historic" ? aws_dynamodb_table.source.arn : null
  restore_to_latest_time   = each.key == "latest"
  restore_date_time        = each.key == "historic" ? var.restore_time : null
  attribute {
    name = "pk"
    type = "S"
  }
  tags = { Role = each.key }
}
data "aws_dynamodb_table" "source" { name = aws_dynamodb_table.source.name }
output "table" { value = aws_dynamodb_table.source.name }
output "recovery" { value = data.aws_dynamodb_table.source.point_in_time_recovery }
output "restored" { value = { for key, table in aws_dynamodb_table.restored : key => table.name } }
