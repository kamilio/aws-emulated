terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "revision" { default = "one" }
variable "export" { default = "DISABLED" }
variable "domain" { default = "app.example.com" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { acm = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_acm_certificate" "app" {
  domain_name               = var.domain
  subject_alternative_names = ["*.example.com", "example.com"]
  validation_method         = "DNS"
  key_algorithm             = "EC_prime256v1"
  options {
    certificate_transparency_logging_preference = "DISABLED"
    export                                      = var.export
  }
  tags = { Revision = var.revision }
  lifecycle { create_before_destroy = true }
}
# Local ACM approves domains immediately. Route 53 is not required for local issuance.
resource "aws_acm_certificate_validation" "app" {
  certificate_arn         = aws_acm_certificate.app.arn
  validation_record_fqdns = [for option in aws_acm_certificate.app.domain_validation_options : option.resource_record_name]
}
data "aws_acm_certificate" "selected" {
  domain      = var.domain
  types       = ["AMAZON_ISSUED"]
  key_types   = ["EC_prime256v1"]
  most_recent = true
  depends_on  = [aws_acm_certificate_validation.app]
}
output "arn" { value = aws_acm_certificate_validation.app.certificate_arn }
output "selected" { value = data.aws_acm_certificate.selected.arn }
output "validation" { value = aws_acm_certificate.app.domain_validation_options }
