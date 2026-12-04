terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "logs_endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "kinesis_endpoint" { type = string }
variable "updated" { default = false }
variable "replace_selection" { default = false }
variable "include_metric" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cloudwatchlogs = var.logs_endpoint
    sts            = var.sts_endpoint
    kinesis        = var.kinesis_endpoint
  }
}
resource "aws_kinesis_stream" "target" {
  name        = "account-policy-target"
  shard_count = 1
}
locals {
  policies = merge({
    SUBSCRIPTION_FILTER_POLICY = {
      document = jsonencode({
        DestinationArn = aws_kinesis_stream.target.arn
        FilterPattern  = var.updated ? "ERROR" : ""
        Distribution   = "Random"
        RoleArn        = "arn:aws:iam::000000000000:role/logs"
      })
      selection = var.replace_selection ? "LogGroupName NOT IN [\"/central\", \"/excluded\"]" : "LogGroupName NOT IN [\"/central\"]"
    }
    DATA_PROTECTION_POLICY = {
      document = jsonencode({
        Name    = "protect"
        Version = "2021-06-01"
        Statement = [
          {
            Sid            = "audit"
            DataIdentifier = ["arn:aws:dataprotection::aws:data-identifier/EmailAddress"]
            Operation      = { Audit = { FindingsDestination = {} } }
          },
          {
            Sid            = "redact"
            DataIdentifier = ["arn:aws:dataprotection::aws:data-identifier/EmailAddress"]
            Operation      = { Deidentify = { MaskConfig = {} } }
          }
        ]
        Description = var.updated ? "Updated configuration" : "Initial configuration"
      })
      selection = null
    }
    FIELD_INDEX_POLICY = {
      document  = jsonencode({ Fields = var.updated ? ["requestId", "userId"] : ["requestId"] })
      selection = "LogGroupNamePrefix = '/application/'"
    }
    TRANSFORMER_POLICY = {
      document  = jsonencode([{ parseJSON = { source = "@message" } }])
      selection = "LogGroupNamePrefix = '/application/'"
    }
    }, var.include_metric ? {
    METRIC_EXTRACTION_POLICY = {
      document  = jsonencode({ DisableMetricExtraction = var.updated })
      selection = "LogGroupNamePrefix IN [\"/application/\"]"
    }
  } : {})
}
resource "aws_cloudwatch_log_account_policy" "policy" {
  for_each           = local.policies
  policy_name        = format("local-%s", lower(each.key))
  policy_type        = each.key
  policy_document    = each.value.document
  scope              = "ALL"
  selection_criteria = each.value.selection
}
output "policies" { value = aws_cloudwatch_log_account_policy.policy }
