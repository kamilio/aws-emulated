terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "revision" { default = "one" }
variable "fixed_rate" { default = 0.25 }
variable "resource_arn" { default = "*" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    xray = var.endpoint
    sts  = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_xray_sampling_rule" "application" {
  rule_name      = "rust-local-application"
  priority       = 10
  fixed_rate     = var.fixed_rate
  reservoir_size = 3
  service_name   = "orders-${var.revision}"
  service_type   = "*"
  host           = "*"
  http_method    = "*"
  url_path       = "/*"
  version        = 1
  resource_arn   = var.resource_arn
  attributes     = { environment = "local", revision = var.revision }
  tags           = { Revision = var.revision }
}
output "rule_name" { value = aws_xray_sampling_rule.application.rule_name }
output "rule_arn" { value = aws_xray_sampling_rule.application.arn }
