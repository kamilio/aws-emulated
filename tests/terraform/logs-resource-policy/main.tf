terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { cloudwatchlogs = var.endpoint }
}
resource "aws_cloudwatch_log_group" "app" {
  name              = "/local/resource-policy"
  retention_in_days = 7
}
resource "aws_cloudwatch_log_resource_policy" "app" {
  policy_name = "local-delivery"
  policy_document = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = var.revision
      Effect    = "Allow"
      Principal = { Service = "route53.amazonaws.com" }
      Action    = ["logs:CreateLogStream", "logs:PutLogEvents"]
      Resource  = "${aws_cloudwatch_log_group.app.arn}:*"
      Condition = { StringEquals = { "aws:SourceAccount" = "000000000000" } }
    }]
  })
}
