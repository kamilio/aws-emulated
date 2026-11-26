terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "enabled" { default = true }
variable "batch_size" { default = 2 }
variable "window" { default = 1 }
variable "value" { default = "development" }
variable "filter_enabled" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2    = var.endpoint
    kafka  = var.endpoint
    lambda = var.endpoint
    sqs    = var.endpoint
    sts    = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_vpc" "app" { cidr_block = "10.85.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id     = aws_vpc.app.id
  cidr_block = "10.85.0.0/24"
}
resource "aws_security_group" "kafka" {
  name   = "lambda-kafka"
  vpc_id = aws_vpc.app.id
}
resource "aws_msk_cluster" "app" {
  cluster_name           = "lambda-source"
  kafka_version          = "3.9.x"
  number_of_broker_nodes = 1
  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = [aws_subnet.app.id]
    security_groups = [aws_security_group.kafka.id]
  }
  client_authentication { unauthenticated = true }
  encryption_info {
    encryption_in_transit {
      client_broker = "PLAINTEXT"
      in_cluster    = true
    }
  }
}
resource "aws_sqs_queue" "audit" { name = "lambda-kafka-audit" }
resource "aws_lambda_function" "app" {
  function_name    = "lambda-kafka-worker"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  description      = var.value
  timeout          = 10
  memory_size      = 256
  environment { variables = { AUDIT = aws_sqs_queue.audit.url } }
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
resource "aws_lambda_event_source_mapping" "kafka" {
  event_source_arn                   = aws_msk_cluster.app.arn
  function_name                      = aws_lambda_alias.live.arn
  topics                             = ["lambda-source"]
  starting_position                  = "TRIM_HORIZON"
  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.window
  enabled                            = var.enabled
  amazon_managed_kafka_event_source_config { consumer_group_id = "lambda-source" }
  dynamic "filter_criteria" {
    for_each = var.filter_enabled ? [1] : []
    content {
      filter { pattern = jsonencode({ value = { action = [var.value] } }) }
    }
  }
  tags = { Team = var.value }
}
output "mapping_id" { value = aws_lambda_event_source_mapping.kafka.uuid }
output "bootstrap" { value = aws_msk_cluster.app.bootstrap_brokers }
output "cluster_arn" { value = aws_msk_cluster.app.arn }
output "audit_url" { value = aws_sqs_queue.audit.url }
