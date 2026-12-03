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
variable "auto_create_topics" { default = true }
variable "broker_count" { default = 2 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2   = lookup(var.service_endpoints, "ec2", var.endpoint)
    kafka = lookup(var.service_endpoints, "kafka", var.endpoint)
    iam   = lookup(var.service_endpoints, "iam", var.endpoint)
    sts   = lookup(var.service_endpoints, "sts", var.endpoint)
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
  name   = "kafka-iam"
  vpc_id = aws_vpc.app.id
}
resource "aws_msk_configuration" "app" {
  name              = "kafka-iam"
  kafka_versions    = ["3.9.x"]
  server_properties = "auto.create.topics.enable=${var.auto_create_topics}\ndefault.replication.factor=1\n"
}
resource "aws_msk_cluster" "app" {
  cluster_name           = "kafka-iam"
  kafka_version          = "3.9.x"
  number_of_broker_nodes = var.broker_count
  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = aws_subnet.app[*].id
    security_groups = [aws_security_group.kafka.id]
    storage_info {
      ebs_storage_info { volume_size = 10 }
    }
  }
  client_authentication {
    sasl { iam = true }
  }
  configuration_info {
    arn      = aws_msk_configuration.app.arn
    revision = aws_msk_configuration.app.latest_revision
  }
  tags = { Environment = var.environment }
}
output "bootstrap_brokers_sasl_iam" { value = aws_msk_cluster.app.bootstrap_brokers_sasl_iam }
output "cluster_arn" { value = aws_msk_cluster.app.arn }


data "aws_iam_role" "kafka" {
  count      = contains(keys(var.service_endpoints), "iam") ? 1 : 0
  name       = "AWSServiceRoleForKafka"
  depends_on = [aws_msk_cluster.app]
}
output "service_role_arn" { value = try(data.aws_iam_role.kafka[0].arn, null) }
