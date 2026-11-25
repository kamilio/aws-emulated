terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "heading" { default = "Local production environment" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudwatch = var.endpoint
    sts        = var.endpoint
  }
}
resource "aws_cloudwatch_dashboard" "app" {
  dashboard_name = "local-application"
  dashboard_body = jsonencode({
    widgets = [
      { type = "text", x = 0, y = 0, width = 24, height = 3, properties = { markdown = var.heading } },
      { type = "metric", x = 0, y = 3, width = 12, height = 6, properties = {
        metrics = [["Development", "Requests", "Service", "api"]]
        region  = "us-east-1"
        stat    = "Sum"
        period  = 60
        title   = "Application requests"
      } }
    ]
  })
}
output "dashboard_arn" { value = aws_cloudwatch_dashboard.app.dashboard_arn }
