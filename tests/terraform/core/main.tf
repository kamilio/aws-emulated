terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.70.0"
    }
  }
}

variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}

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
    sqs   = var.endpoint
    sts   = var.endpoint
  }
  default_tags {
    tags = { Environment = "local" }
  }
}

resource "aws_sqs_queue" "dead_letter" {
  name = "rust-terraform-dead-letter"
}

resource "aws_sqs_queue" "jobs" {
  name                       = "rust-terraform-jobs"
  visibility_timeout_seconds = 10
  message_retention_seconds  = 86400
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dead_letter.arn
    maxReceiveCount     = 3
  })
}

resource "aws_vpc" "app" {
  cidr_block           = "10.89.0.0/16"
  enable_dns_hostnames = true
  tags                 = { Name = "rust-terraform" }
}

resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.89.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}

resource "aws_security_group" "kafka" {
  name        = "rust-terraform-kafka"
  description = "Local Kafka brokers"
  vpc_id      = aws_vpc.app.id
}

resource "aws_vpc_security_group_ingress_rule" "kafka" {
  security_group_id = aws_security_group.kafka.id
  cidr_ipv4         = aws_vpc.app.cidr_block
  ip_protocol       = "tcp"
  from_port         = 9092
  to_port           = 9092
}

resource "aws_msk_configuration" "app" {
  name              = "rust-terraform-kafka"
  kafka_versions    = ["3.9.x"]
  server_properties = "auto.create.topics.enable=true\ndefault.replication.factor=1\n"
}

resource "aws_msk_cluster" "app" {
  cluster_name           = "rust-terraform-kafka"
  kafka_version          = "3.9.x"
  number_of_broker_nodes = 2
  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = aws_subnet.app[*].id
    security_groups = [aws_security_group.kafka.id]
    storage_info {
      ebs_storage_info {
        volume_size = 10
      }
    }
  }
  client_authentication {
    unauthenticated = true
  }
  encryption_info {
    encryption_in_transit {
      client_broker = "PLAINTEXT"
      in_cluster    = true
    }
  }
  configuration_info {
    arn      = aws_msk_configuration.app.arn
    revision = aws_msk_configuration.app.latest_revision
  }
}

output "queue_url" {
  value = aws_sqs_queue.jobs.url
}

output "bootstrap_brokers" {
  value = aws_msk_cluster.app.bootstrap_brokers
}
