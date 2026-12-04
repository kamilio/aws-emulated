terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "revision" { default = "one" }
variable "sample_rate" { default = 0.25 }
variable "domains" {
  type    = list(string)
  default = []
}
provider "aws" {
  region                  = "us-east-1"
  access_key              = "test"
  secret_key              = "test"
  skip_metadata_api_check = true
  endpoints {
    rum = var.endpoint
    sts = var.sts_endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_rum_app_monitor" "application" {
  name           = "local-application"
  domain         = length(var.domains) == 0 ? "example.com" : null
  domain_list    = length(var.domains) == 0 ? null : var.domains
  cw_log_enabled = var.revision == "two"
  app_monitor_configuration {
    allow_cookies       = var.revision == "one"
    enable_xray         = true
    session_sample_rate = var.sample_rate
    telemetries         = ["errors", "performance", "http"]
    favorite_pages      = ["/${var.revision}/home"]
    included_pages      = ["/${var.revision}/*"]
  }
  custom_events { status = "ENABLED" }
  tags = { Revision = var.revision }
}
output "arn" { value = aws_rum_app_monitor.application.arn }
output "id" { value = aws_rum_app_monitor.application.app_monitor_id }
