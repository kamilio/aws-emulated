terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "environment" { default = "development" }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3  = local.endpoints.s3
    sqs = local.endpoints.sqs
    sns = local.endpoints.sns
  }
}
resource "aws_s3_bucket" "app" {
  bucket        = "standalone-fanout"
  force_destroy = true
}
resource "aws_sqs_queue" "events" { name = "standalone-fanout" }
resource "aws_sns_topic" "events" { name = "standalone-fanout" }
resource "aws_sns_topic_policy" "events" {
  arn = aws_sns_topic.events.arn
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Principal = { Service = "s3.amazonaws.com" },
    Action = "sns:Publish", Resource = aws_sns_topic.events.arn,
    Condition = { ArnEquals = { "aws:SourceArn" = aws_s3_bucket.app.arn } }
  }] })
}
resource "aws_sns_topic_subscription" "events" {
  topic_arn = aws_sns_topic.events.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.events.arn
}
resource "aws_s3_bucket_notification" "events" {
  bucket = aws_s3_bucket.app.id
  topic {
    id            = "independent-topic"
    topic_arn     = aws_sns_topic.events.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "${var.environment}/"
  }
  depends_on = [aws_sns_topic_subscription.events, aws_sns_topic_policy.events]
}
resource "aws_s3_object" "event" {
  bucket     = aws_s3_bucket.app.id
  key        = "${var.environment}/probe"
  content    = var.environment
  depends_on = [aws_s3_bucket_notification.events]
}
output "subscription" { value = aws_sns_topic_subscription.events.arn }
