terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3               = var.endpoint
    sqs              = var.endpoint
    sns              = var.endpoint
    sts              = var.endpoint
    cloudwatchevents = var.endpoint
  }
}
resource "aws_s3_bucket" "events" {
  bucket        = "terraform-object-events"
  force_destroy = true
}
resource "aws_sqs_queue" "direct" { name = "direct-object-events" }
resource "aws_sqs_queue" "fanout" { name = "topic-object-events" }
resource "aws_sns_topic" "objects" { name = "object-events" }
resource "aws_sns_topic_policy" "objects" {
  arn = aws_sns_topic.objects.arn
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Principal = { Service = "s3.amazonaws.com" },
    Action = "sns:Publish", Resource = aws_sns_topic.objects.arn,
    Condition = { ArnEquals = { "aws:SourceArn" = aws_s3_bucket.events.arn } }
  }] })
}
resource "aws_sns_topic_subscription" "objects" {
  topic_arn = aws_sns_topic.objects.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.fanout.arn
}
resource "aws_s3_bucket_notification" "events" {
  bucket      = aws_s3_bucket.events.id
  eventbridge = true
  queue {
    id            = "direct"
    queue_arn     = aws_sqs_queue.direct.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "${var.environment}/queue/"
    filter_suffix = ".json"
  }
  topic {
    id            = "fanout"
    topic_arn     = aws_sns_topic.objects.arn
    events        = ["s3:ObjectCreated:*", "s3:ObjectRemoved:*"]
    filter_prefix = "${var.environment}/topic/"
  }
  depends_on = [aws_sns_topic_subscription.objects, aws_sns_topic_policy.objects]
}
output "bucket" { value = aws_s3_bucket.events.id }
output "queue" { value = aws_sqs_queue.direct.url }
output "fanout" { value = aws_sqs_queue.fanout.url }

resource "aws_sqs_queue" "bridge" { name = "eventbridge-object-events" }
resource "aws_cloudwatch_event_rule" "objects" {
  name = "s3-object-events"
  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.events.id] }
      object = { key = [{ prefix = "${var.environment}/bridge/" }] }
    }
  })
}
resource "aws_cloudwatch_event_target" "objects" {
  rule      = aws_cloudwatch_event_rule.objects.name
  target_id = "queue"
  arn       = aws_sqs_queue.bridge.arn
}
output "bridge" { value = aws_sqs_queue.bridge.url }
