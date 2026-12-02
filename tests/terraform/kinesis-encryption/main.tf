terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "encryption" { default = "alias" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    kinesis = lookup(var.service_endpoints, "kinesis", var.endpoint)
    kms     = lookup(var.service_endpoints, "kms", var.endpoint)
  }
}
resource "aws_kms_key" "first" {
  description             = "Kinesis original key"
  deletion_window_in_days = 7
}
resource "aws_kms_key" "second" {
  description             = "Kinesis replacement key"
  deletion_window_in_days = 7
}
resource "aws_kms_alias" "events" {
  name          = "alias/terraform-kinesis"
  target_key_id = aws_kms_key.first.key_id
}
locals {
  keys = {
    alias     = aws_kms_alias.events.name
    alias_arn = aws_kms_alias.events.arn
    key       = aws_kms_key.second.arn
    managed   = "alias/aws/kinesis"
    none      = null
  }
}
resource "aws_kinesis_stream" "events" {
  name            = "terraform-encrypted"
  shard_count     = 1
  encryption_type = var.encryption == "none" ? "NONE" : "KMS"
  kms_key_id      = local.keys[var.encryption]
}
data "aws_kinesis_stream" "events" {
  name = aws_kinesis_stream.events.name
}
output "name" { value = data.aws_kinesis_stream.events.name }
output "arn" { value = data.aws_kinesis_stream.events.arn }
output "key" { value = local.keys[var.encryption] }
