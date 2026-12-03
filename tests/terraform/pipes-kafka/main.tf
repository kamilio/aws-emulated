terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "revision" { default = "one" }
variable "scram" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2            = var.endpoints["ec2"]
    kafka          = var.endpoints["kafka"]
    pipes          = var.endpoints["pipes"]
    sqs            = var.endpoints["sqs"]
    sts            = var.endpoints["sts"]
    kms            = lookup(var.endpoints, "kms", null)
    secretsmanager = lookup(var.endpoints, "secretsmanager", null)
  }
}
resource "aws_vpc" "app" { cidr_block = "10.92.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.92.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_security_group" "app" {
  name   = "pipes-kafka"
  vpc_id = aws_vpc.app.id
}
resource "aws_msk_cluster" "app" {
  cluster_name           = "pipes-kafka"
  kafka_version          = "3.9.x"
  number_of_broker_nodes = 2
  broker_node_group_info {
    client_subnets  = aws_subnet.app[*].id
    security_groups = [aws_security_group.app.id]
    instance_type   = "kafka.t3.small"
  }
  dynamic "client_authentication" {
    for_each = var.scram ? [true] : []
    content {
      sasl { scram = true }
      unauthenticated = false
    }
  }
  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }
  tags = { Revision = var.revision }
}
resource "aws_kms_key" "scram" {
  count = var.scram ? 1 : 0
}
resource "aws_secretsmanager_secret" "scram" {
  for_each                = var.scram ? toset(["one", "two"]) : toset([])
  name                    = "AmazonMSK_pipes_${each.key}"
  kms_key_id              = aws_kms_key.scram[0].arn
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "scram" {
  for_each      = var.scram ? toset(["one", "two"]) : toset([])
  secret_id     = aws_secretsmanager_secret.scram[each.key].id
  secret_string = jsonencode({ username = each.key, password = "${each.key}-terraform-scram-password" })
}
resource "aws_msk_scram_secret_association" "app" {
  count           = var.scram ? 1 : 0
  cluster_arn     = aws_msk_cluster.app.arn
  secret_arn_list = [for secret in aws_secretsmanager_secret.scram : secret.arn]
  depends_on      = [aws_secretsmanager_secret_version.scram]
}
resource "aws_sqs_queue" "target" {
  name = "pipe-target"
  tags = { Revision = var.revision }
}
resource "aws_pipes_pipe" "events" {
  depends_on    = [aws_msk_scram_secret_association.app]
  name          = "kafka-events"
  description   = "Kafka events ${var.revision}"
  role_arn      = "arn:aws:iam::000000000000:role/pipes"
  source        = aws_msk_cluster.app.arn
  target        = aws_sqs_queue.target.arn
  desired_state = "RUNNING"
  source_parameters {
    filter_criteria {
      filter { pattern = jsonencode({ value = { kind = ["keep"] } }) }
    }
    managed_streaming_kafka_parameters {
      dynamic "credentials" {
        for_each = var.scram ? [true] : []
        content { sasl_scram_512_auth = aws_secretsmanager_secret.scram[var.revision].arn }
      }
      topic_name                         = "events"
      consumer_group_id                  = "terraform-pipes"
      starting_position                  = "TRIM_HORIZON"
      batch_size                         = var.revision == "one" ? 2 : 3
      maximum_batching_window_in_seconds = 1
    }
  }
  target_parameters {
    input_template = "{\"revision\":\"${var.revision}\",\"value\":<$.value.message>}"
  }
  tags = { Revision = var.revision }
}
output "cluster" { value = aws_msk_cluster.app.arn }
output "target" { value = aws_sqs_queue.target.id }
output "pipe" { value = aws_pipes_pipe.events.name }

output "secrets" { value = var.scram ? { for name, secret in aws_secretsmanager_secret.scram : name => secret.arn } : null }
