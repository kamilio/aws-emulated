terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "logging_enabled" { default = true }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
variable "environment" { default = "development" }
variable "auto_create_topics" { default = true }
variable "broker_count" { default = 2 }
variable "volume_size" { default = 10 }
variable "enhanced_monitoring" { default = "DEFAULT" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2            = local.endpoints.ec2
    kafka          = local.endpoints.kafka
    sts            = local.endpoints.sts
    cloudwatchlogs = local.endpoints.logs
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "app" { cidr_block = "10.98.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.98.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_security_group" "kafka" {
  name   = "kafka-tls"
  vpc_id = aws_vpc.app.id
}
resource "aws_msk_configuration" "app" {
  name              = "kafka-tls"
  kafka_versions    = ["3.9.x"]
  server_properties = "auto.create.topics.enable=${var.auto_create_topics}\ndefault.replication.factor=1\n"
}
resource "aws_msk_cluster" "app" {
  cluster_name           = "kafka-tls"
  kafka_version          = "3.9.x"
  number_of_broker_nodes = var.broker_count
  enhanced_monitoring    = var.enhanced_monitoring
  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = aws_subnet.app[*].id
    security_groups = [aws_security_group.kafka.id]
    storage_info {
      ebs_storage_info { volume_size = var.volume_size }
    }
  }
  configuration_info {
    arn      = aws_msk_configuration.app.arn
    revision = aws_msk_configuration.app.latest_revision
  }
  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = var.logging_enabled
        log_group = try(aws_cloudwatch_log_group.brokers[0].name, null)
      }
    }
  }
  tags = { Environment = var.environment }
}
output "bootstrap_brokers_tls" { value = aws_msk_cluster.app.bootstrap_brokers_tls }
output "cluster_arn" { value = aws_msk_cluster.app.arn }

resource "aws_cloudwatch_log_group" "brokers" {
  count             = var.logging_enabled ? 1 : 0
  name              = "/aws/msk/kafka-${var.environment}"
  retention_in_days = 7
  tags              = { Environment = var.environment }
}
