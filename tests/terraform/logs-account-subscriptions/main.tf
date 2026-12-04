terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "updated" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "111111111111"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cloudwatchlogs = var.endpoints.logs
    sts            = var.endpoints.sts
  }
}
provider "aws" {
  alias                       = "receiver"
  region                      = "us-east-1"
  access_key                  = "222222222222"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cloudwatchlogs = var.endpoints.logs
    kinesis        = var.endpoints.kinesis
    iam            = var.endpoints.iam
    sts            = var.endpoints.sts
  }
}
resource "aws_kinesis_stream" "receiver" {
  provider    = aws.receiver
  name        = "cross-account-logs"
  shard_count = 1
}
resource "aws_iam_role" "delivery" {
  provider = aws.receiver
  name     = "cross-account-log-delivery"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Principal = { Service = "logs.amazonaws.com" }, Action = "sts:AssumeRole"
  }] })
}
resource "aws_iam_role_policy" "delivery" {
  provider = aws.receiver
  name     = "write-stream"
  role     = aws_iam_role.delivery.name
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Action = "kinesis:PutRecord", Resource = aws_kinesis_stream.receiver.arn
  }] })
}
resource "aws_cloudwatch_log_destination" "receiver" {
  provider   = aws.receiver
  name       = "cross-account-logs"
  target_arn = aws_kinesis_stream.receiver.arn
  role_arn   = aws_iam_role.delivery.arn
  tags       = { Environment = var.updated ? "updated" : "initial" }
}
resource "aws_cloudwatch_log_destination_policy" "sender" {
  provider         = aws.receiver
  destination_name = aws_cloudwatch_log_destination.receiver.name
  access_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Principal = { AWS = "arn:aws:iam::111111111111:root" },
    Action = "logs:PutSubscriptionFilter", Resource = aws_cloudwatch_log_destination.receiver.arn
  }] })
}
resource "aws_cloudwatch_log_group" "source" {
  name = "/cross-account/application"
}
resource "aws_cloudwatch_log_stream" "source" {
  name           = "app"
  log_group_name = aws_cloudwatch_log_group.source.name
}
resource "aws_cloudwatch_log_account_policy" "receiver" {
  policy_name = "central"
  policy_type = "SUBSCRIPTION_FILTER_POLICY"
  policy_document = jsonencode({
    DestinationArn = aws_cloudwatch_log_destination.receiver.arn
    FilterPattern  = var.updated ? "" : "ERROR"
    Distribution   = var.updated ? "Random" : "ByLogStream"
  })
  selection_criteria = "LogGroupName NOT IN [\"/cross-account/excluded\"]"
  depends_on         = [aws_cloudwatch_log_destination_policy.sender]
}
output "destination_arn" { value = aws_cloudwatch_log_destination.receiver.arn }
output "stream_name" { value = aws_kinesis_stream.receiver.name }
