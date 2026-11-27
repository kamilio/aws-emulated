terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "webhook" { type = string }
variable "raw" { default = false }
variable "custom_policy" { default = true }
variable "kind" { default = "created" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    sns = var.endpoint
  }
}
resource "aws_sns_topic" "events" {
  name              = "terraform-http-events"
  signature_version = 2
  delivery_policy = var.custom_policy ? jsonencode({ http = {
    defaultHealthyRetryPolicy = {
      minDelayTarget    = 1, maxDelayTarget = 2, numRetries = 3,
      numNoDelayRetries = 0, numMinDelayRetries = 0, numMaxDelayRetries = 0,
      backoffFunction   = "linear"
    }
    disableSubscriptionOverrides = false
  } }) : null
}
resource "aws_sns_topic_subscription" "events" {
  topic_arn                       = aws_sns_topic.events.arn
  protocol                        = "http"
  endpoint                        = var.webhook
  endpoint_auto_confirms          = true
  confirmation_timeout_in_minutes = 1
  raw_message_delivery            = var.raw
  filter_policy_scope             = "MessageBody"
  filter_policy                   = jsonencode({ kind = [var.kind] })
  delivery_policy = var.custom_policy ? jsonencode({
    healthyRetryPolicy = {
      minDelayTarget    = 1, maxDelayTarget = 2, numRetries = 2,
      numNoDelayRetries = 1, numMinDelayRetries = 0, numMaxDelayRetries = 0,
      backoffFunction   = "linear"
    }
    requestPolicy = { headerContentType = "application/json" }
  }) : null
}
output "topic" { value = aws_sns_topic.events.arn }
output "subscription" { value = aws_sns_topic_subscription.events.arn }
