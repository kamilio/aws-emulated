terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "= 6.70.0" }
    random = { source = "hashicorp/random", version = "~> 3.6" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type = map(string)
  default = {}
}
variable "environment" { default = "development" }
variable "auto_create_topics" { default = true }
variable "broker_count" { default = 2 }
variable "client_authentication" {
  type    = any
  default = { unauthenticated = true }
}
variable "client_broker" { default = "TLS" }
variable "configuration_overrides" {
  type    = map(string)
  default = {}
}
variable "enable_storage_autoscaling" { default = false }
variable "scaling_max_capacity" { default = 30 }
variable "scaling_target_value" { default = 70 }
variable "enable_logging" { default = false }
variable "enable_policy" { default = false }
variable "policy_sid" { default = "Development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2                    = lookup(var.service_endpoints, "ec2", var.endpoint)
    kafka                  = lookup(var.service_endpoints, "kafka", var.endpoint)
    applicationautoscaling = lookup(var.service_endpoints, "application-autoscaling", var.endpoint)
    cloudwatchlogs         = lookup(var.service_endpoints, "logs", var.endpoint)
    sts                    = lookup(var.service_endpoints, "sts", var.endpoint)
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
module "cluster" {
  source  = "terraform-aws-modules/msk-kafka-cluster/aws"
  version = "3.3.0"

  name                                   = "kafka-module"
  kafka_version                          = "3.9.x"
  client_authentication                  = var.client_authentication
  encryption_in_transit_client_broker    = var.client_broker
  number_of_broker_nodes                 = var.broker_count
  broker_node_instance_type              = "kafka.t3.small"
  broker_node_client_subnets             = aws_subnet.app[*].id
  broker_node_security_groups            = [aws_security_group.kafka.id]
  broker_node_storage_info               = { ebs_storage_info = { volume_size = 10 } }
  create_cloudwatch_log_group            = var.enable_logging
  cloudwatch_logs_enabled                = var.enable_logging
  cloudwatch_log_group_name              = var.enable_logging ? "/aws/msk/kafka-${var.environment}" : null
  cloudwatch_log_group_retention_in_days = 7
  enable_storage_autoscaling             = var.enable_storage_autoscaling
  scaling_max_capacity                   = var.scaling_max_capacity
  scaling_target_value                   = var.scaling_target_value
  create_cluster_policy                  = var.enable_policy
  cluster_policy_statements = {
    local = {
      sid        = var.policy_sid
      actions    = ["kafka:DescribeClusterV2", "kafka:GetBootstrapBrokers"]
      principals = [{ type = "AWS", identifiers = ["arn:aws:iam::000000000000:root"] }]
    }
  }
  configuration_server_properties = merge({
    "auto.create.topics.enable"  = tostring(var.auto_create_topics)
    "default.replication.factor" = "1"
    "num.partitions"             = "3"
    "log.retention.hours"        = "168"
    "log.retention.bytes"        = "67108864"
    "message.max.bytes"          = "2097152"
  }, var.configuration_overrides)
  tags = { Environment = var.environment }
}
output "bootstrap_brokers_tls" { value = module.cluster.bootstrap_brokers_tls }
output "cluster_arn" { value = module.cluster.arn }
