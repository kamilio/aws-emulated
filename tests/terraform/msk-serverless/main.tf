terraform {
  required_version = ">= 1.15.8"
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
  endpoints {
    ec2   = var.endpoint
    kafka = var.endpoint
    sts   = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "app" {
  count      = 2
  cidr_block = "10.${248 + count.index}.0.0/16"
}
resource "aws_subnet" "app" {
  count             = 4
  vpc_id            = aws_vpc.app[floor(count.index / 2)].id
  cidr_block        = "10.${248 + floor(count.index / 2)}.${count.index % 2}.0/24"
  availability_zone = "us-east-1${count.index % 2 == 0 ? "a" : "b"}"
}
resource "aws_security_group" "kafka" {
  name   = "kafka-serverless"
  vpc_id = aws_vpc.app[0].id
}
resource "aws_msk_serverless_cluster" "app" {
  cluster_name = "kafka-serverless"
  client_authentication {
    sasl {
      iam { enabled = true }
    }
  }
  vpc_config {
    subnet_ids         = slice(aws_subnet.app[*].id, 0, 2)
    security_group_ids = [aws_security_group.kafka.id]
  }
  vpc_config {
    subnet_ids = slice(aws_subnet.app[*].id, 2, 4)
  }
  tags = { Environment = var.environment }
}
output "bootstrap_brokers_sasl_iam" { value = aws_msk_serverless_cluster.app.bootstrap_brokers_sasl_iam }
output "cluster_arn" { value = aws_msk_serverless_cluster.app.arn }
output "cluster_uuid" { value = aws_msk_serverless_cluster.app.cluster_uuid }

data "aws_msk_bootstrap_brokers" "app" {
  cluster_arn = aws_msk_serverless_cluster.app.arn
}
output "discovered_bootstrap" { value = data.aws_msk_bootstrap_brokers.app.bootstrap_brokers_sasl_iam }
