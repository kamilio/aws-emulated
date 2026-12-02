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
variable "enabled" { default = true }
variable "batch_size" { default = 2 }
variable "window" { default = 1 }
variable "value" { default = "development" }
variable "filter_enabled" { default = true }
variable "scram" { default = false }
variable "password" {
  default   = "terraform-scram-password"
  sensitive = true
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
    ec2            = lookup(var.service_endpoints, "ec2", var.endpoint)
    kafka          = lookup(var.service_endpoints, "kafka", var.endpoint)
    lambda         = lookup(var.service_endpoints, "lambda", var.endpoint)
    sqs            = lookup(var.service_endpoints, "sqs", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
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
  client_authentication {
    unauthenticated = !var.scram
    dynamic "sasl" {
      for_each = var.scram ? [1] : []
      content { scram = true }
    }
  }
  encryption_info {
    encryption_in_transit {
      client_broker = var.scram ? "TLS" : "PLAINTEXT"
      in_cluster    = true
    }
  }
}
resource "aws_kms_key" "auth" { count = var.scram ? 1 : 0 }
resource "aws_secretsmanager_secret" "auth" {
  count                   = var.scram ? 1 : 0
  name                    = "AmazonMSK_lambda"
  kms_key_id              = aws_kms_key.auth[0].arn
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "auth" {
  count         = var.scram ? 1 : 0
  secret_id     = aws_secretsmanager_secret.auth[0].id
  secret_string = jsonencode({ username = "terraform", password = var.password })
}
resource "aws_msk_scram_secret_association" "auth" {
  count           = var.scram ? 1 : 0
  cluster_arn     = aws_msk_cluster.app.arn
  secret_arn_list = [aws_secretsmanager_secret.auth[0].arn]
  depends_on      = [aws_secretsmanager_secret_version.auth]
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
  environment { variables = { AUDIT = aws_sqs_queue.audit.url, AWS_ENDPOINT_URL_SQS = lookup(var.service_endpoints, "sqs", var.endpoint) } }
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
  depends_on                         = [aws_msk_scram_secret_association.auth]
  dynamic "source_access_configuration" {
    for_each = var.scram ? [1] : []
    content {
      type = "SASL_SCRAM_512_AUTH"
      uri  = aws_secretsmanager_secret.auth[0].arn
    }
  }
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
output "bootstrap" { value = var.scram ? aws_msk_cluster.app.bootstrap_brokers_sasl_scram : aws_msk_cluster.app.bootstrap_brokers }
output "cluster_arn" { value = aws_msk_cluster.app.arn }
output "audit_url" { value = aws_sqs_queue.audit.url }
