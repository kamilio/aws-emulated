terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "value" { default = "development" }
variable "enabled" { default = true }
variable "consumer_name" { default = null }
variable "batch_size" { default = 2 }
variable "window" { default = 1 }
variable "shards" { default = 1 }
variable "retries" { default = -1 }
variable "bisect" { default = false }
variable "mode" { default = "success" }
variable "destination" { default = "sqs" }
variable "encrypt_s3" { default = false }
variable "record_age" { default = -1 }
variable "filter_excluded" { default = "dropped" }
variable "filter_enabled" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    kinesis = lookup(var.service_endpoints, "kinesis", var.endpoint)
    lambda  = lookup(var.service_endpoints, "lambda", var.endpoint)
    sqs     = lookup(var.service_endpoints, "sqs", var.endpoint)
    s3      = lookup(var.service_endpoints, "s3", var.endpoint)
    kms     = lookup(var.service_endpoints, "kms", var.endpoint)
    sns     = lookup(var.service_endpoints, "sns", var.endpoint)
    sts     = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_kinesis_stream" "source" {
  name        = "rust-terraform-lambda-stream"
  shard_count = var.shards
  tags        = { Team = var.value }
}
resource "aws_kinesis_stream_consumer" "source" {
  count      = var.consumer_name == null ? 0 : 1
  name       = var.consumer_name
  stream_arn = aws_kinesis_stream.source.arn
}
resource "aws_sqs_queue" "audit" {
  name = "rust-terraform-stream-audit"
}
resource "aws_sqs_queue" "dead" {
  name = "rust-terraform-stream-dead"
}
resource "aws_sns_topic" "dead" {
  name = "rust-terraform-stream-dead"
}
resource "aws_sns_topic_subscription" "dead" {
  topic_arn            = aws_sns_topic.dead.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.dead.arn
  raw_message_delivery = true
}
resource "aws_s3_bucket" "dead" {
  bucket        = "rust-terraform-stream-dead"
  force_destroy = true
}
resource "aws_s3_bucket_versioning" "dead" {
  bucket = aws_s3_bucket.dead.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_kms_key" "failure" {
  count                   = var.encrypt_s3 ? 1 : 0
  description             = "Lambda stream failures: ${var.value}"
  deletion_window_in_days = 7
}
resource "aws_s3_bucket_server_side_encryption_configuration" "dead" {
  count  = var.encrypt_s3 ? 1 : 0
  bucket = aws_s3_bucket.dead.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.failure[0].arn
    }
  }
}
resource "aws_lambda_function" "app" {
  function_name    = "rust-terraform-stream-worker"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  description      = var.value
  timeout          = 10
  memory_size      = 256
  environment { variables = { GREETING = var.value, AUDIT = aws_sqs_queue.audit.url, MODE = var.mode, AWS_ENDPOINT_URL_SQS = lookup(var.service_endpoints, "sqs", var.endpoint) } }
  tags = { Team = var.value }
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
resource "aws_lambda_event_source_mapping" "stream" {
  event_source_arn                   = var.consumer_name == null ? aws_kinesis_stream.source.arn : aws_kinesis_stream_consumer.source[0].arn
  function_name                      = aws_lambda_alias.live.arn
  starting_position                  = "TRIM_HORIZON"
  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.window
  enabled                            = var.enabled
  function_response_types            = ["ReportBatchItemFailures"]
  dynamic "filter_criteria" {
    for_each = var.filter_enabled ? [1] : []
    content {
      filter { pattern = jsonencode({ partitionKey = [{ "anything-but" = var.filter_excluded }] }) }
    }
  }
  parallelization_factor         = 1
  maximum_retry_attempts         = var.retries
  maximum_record_age_in_seconds  = var.record_age
  bisect_batch_on_function_error = var.bisect
  tumbling_window_in_seconds     = 0
  destination_config {
    on_failure { destination_arn = var.destination == "s3" ? aws_s3_bucket.dead.arn : var.destination == "sns" ? aws_sns_topic.dead.arn : aws_sqs_queue.dead.arn }
  }
  tags = { Team = var.value }
}
output "mapping_id" { value = aws_lambda_event_source_mapping.stream.uuid }
output "stream" { value = aws_kinesis_stream.source.name }
output "audit_url" { value = aws_sqs_queue.audit.url }
output "version" { value = aws_lambda_function.app.version }

output "dead_url" { value = aws_sqs_queue.dead.url }

output "dead_bucket" { value = aws_s3_bucket.dead.id }

output "filter_excluded" { value = var.filter_excluded }

output "consumer_arn" { value = try(aws_kinesis_stream_consumer.source[0].arn, null) }

output "failure_key_arn" { value = try(aws_kms_key.failure[0].arn, null) }
