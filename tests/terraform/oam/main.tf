terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "revision" { default = "one" }
variable "filters" { default = true }
variable "resource_types" {
  type    = set(string)
  default = ["AWS::CloudWatch::Metric", "AWS::Logs::LogGroup"]
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "111111111111"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { oam = var.endpoint }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
provider "aws" {
  alias                       = "source"
  region                      = "us-east-1"
  access_key                  = "222222222222"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { oam = var.endpoint }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_oam_sink" "monitoring" {
  name = "local-observability"
  tags = { Revision = var.revision }
}
resource "aws_oam_sink_policy" "source" {
  sink_identifier = aws_oam_sink.monitoring.arn
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::222222222222:root" }
      Action    = ["oam:CreateLink", "oam:UpdateLink"]
      Resource  = aws_oam_sink.monitoring.arn
      Condition = { "ForAllValues:StringEquals" = { "oam:ResourceTypes" = var.resource_types } }
    }]
  })
}
resource "aws_oam_link" "application" {
  provider        = aws.source
  sink_identifier = aws_oam_sink.monitoring.arn
  label_template  = "$AccountName"
  resource_types  = var.resource_types
  tags            = { Revision = var.revision }
  depends_on      = [aws_oam_sink_policy.source]
  dynamic "link_configuration" {
    for_each = var.filters ? [1] : []
    content {
      metric_configuration { filter = "Namespace LIKE 'App/%'" }
      log_group_configuration { filter = "LogGroupName LIKE '/app/%'" }
    }
  }
}
output "sink" { value = aws_oam_sink.monitoring.arn }
output "link" { value = aws_oam_link.application.arn }
