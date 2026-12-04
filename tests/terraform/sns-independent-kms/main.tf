terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "revision" { default = "one" }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    sns = local.endpoints.sns
    sqs = local.endpoints.sqs
    kms = local.endpoints.kms
    sts = local.endpoints.sts
  }
}
resource "aws_kms_key" "queue" {
  description = "SNS queue ${var.revision}"
  tags        = { Stage = var.revision }
}
resource "aws_kms_alias" "queue" {
  name          = "alias/sns-queue"
  target_key_id = aws_kms_key.queue.key_id
}
resource "aws_sqs_queue" "events" {
  name                       = "sns-encrypted-events"
  kms_master_key_id          = aws_kms_alias.queue.name
  visibility_timeout_seconds = var.revision == "one" ? 30 : 45
  tags                       = { Stage = var.revision }
}
resource "aws_sns_topic" "events" {
  name         = "sns-encrypted-events"
  display_name = var.revision
  tags         = { Stage = var.revision }
}
resource "aws_sns_topic_subscription" "events" {
  topic_arn            = aws_sns_topic.events.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.events.arn
  raw_message_delivery = var.revision == "one"
  filter_policy        = jsonencode({ stage = [var.revision] })
}
output "resources" {
  value = {
    key_id       = aws_kms_key.queue.key_id
    key_arn      = aws_kms_key.queue.arn
    queue_url    = aws_sqs_queue.events.url
    topic        = aws_sns_topic.events.arn
    subscription = aws_sns_topic_subscription.events.arn
  }
}
