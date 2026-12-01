terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "environment" { default = "development" }
variable "password" { default = "terraform-scram-password" }
variable "username" { default = "terraform-user" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2            = lookup(var.service_endpoints, "ec2", var.endpoint)
    kafka          = lookup(var.service_endpoints, "kafka", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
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
  name   = "kafka-scram"
  vpc_id = aws_vpc.app.id
}
resource "aws_msk_cluster" "app" {
  cluster_name           = "kafka-scram"
  kafka_version          = "3.9.x"
  number_of_broker_nodes = 2
  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = aws_subnet.app[*].id
    security_groups = [aws_security_group.kafka.id]
    storage_info {
      ebs_storage_info { volume_size = 10 }
    }
  }
  client_authentication {
    unauthenticated = false
    sasl { scram = true }
  }
  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }
  tags = { Environment = var.environment }
}
output "bootstrap_brokers_sasl_scram" { value = aws_msk_cluster.app.bootstrap_brokers_sasl_scram }
output "cluster_arn" { value = aws_msk_cluster.app.arn }

resource "aws_kms_key" "scram" { description = "Local Kafka credentials" }
resource "aws_secretsmanager_secret" "scram" {
  name                    = "AmazonMSK_terraform"
  kms_key_id              = aws_kms_key.scram.arn
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "scram" {
  secret_id     = aws_secretsmanager_secret.scram.id
  secret_string = jsonencode({ username = var.username, password = var.password })
}
resource "aws_msk_scram_secret_association" "app" {
  cluster_arn     = aws_msk_cluster.app.arn
  secret_arn_list = [aws_secretsmanager_secret.scram.arn]
  depends_on      = [aws_secretsmanager_secret_version.scram]
}
output "secret_arn" { value = aws_secretsmanager_secret.scram.arn }
