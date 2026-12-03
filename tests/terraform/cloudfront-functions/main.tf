terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "revision" { default = "one" }
variable "publish" { default = true }
variable "attach" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { cloudfront = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_cloudfront_key_value_store" "primary" {
  name    = "primary"
  comment = ""
}
resource "aws_cloudfront_key_value_store" "replacement" {
  name    = "replacement"
  comment = ""
}
resource "aws_cloudfront_function" "application" {
  name                         = "application"
  runtime                      = "cloudfront-js-2.0"
  comment                      = var.revision
  publish                      = var.publish
  tags                         = { Revision = var.revision }
  key_value_store_associations = var.attach ? [var.revision == "one" ? aws_cloudfront_key_value_store.primary.arn : aws_cloudfront_key_value_store.replacement.arn] : []
  code                         = <<-JS
    function handler(event) {
      event.request.headers['x-local'] = {value: '${var.revision}'};
      return event.request;
    }
  JS
}
output "arn" { value = aws_cloudfront_function.application.arn }
output "code" { value = aws_cloudfront_function.application.code }
output "primary" { value = aws_cloudfront_key_value_store.primary.arn }
output "replacement" { value = aws_cloudfront_key_value_store.replacement.arn }
