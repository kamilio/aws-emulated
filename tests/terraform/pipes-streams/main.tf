terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    pipes    = var.endpoints["pipes"]
    kinesis  = var.endpoints["kinesis"]
    dynamodb = var.endpoints["dynamodb"]
    sqs      = var.endpoints["sqs"]
    sts      = var.endpoints["sts"]
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_kinesis_stream" "source" {
  name        = "pipe-kinesis"
  shard_count = 2
  tags        = { Revision = var.revision }
}
resource "aws_dynamodb_table" "source" {
  name             = "pipe-dynamodb"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "pk"
  stream_enabled   = true
  stream_view_type = "NEW_AND_OLD_IMAGES"
  attribute {
    name = "pk"
    type = "S"
  }
  tags = { Revision = var.revision }
}
resource "aws_sqs_queue" "target" {
  for_each = toset(["kinesis", "dynamodb"])
  name     = "pipe-${each.key}-target"
  tags     = { Revision = var.revision }
}
resource "aws_sqs_queue" "dead" {
  name = "pipe-dead"
}
resource "aws_pipes_pipe" "kinesis" {
  name          = "local-kinesis"
  description   = "Stream events ${var.revision}"
  role_arn      = "arn:aws:iam::000000000000:role/pipes"
  source        = aws_kinesis_stream.source.arn
  target        = aws_sqs_queue.target["kinesis"].arn
  desired_state = "RUNNING"
  source_parameters {
    filter_criteria {
      filter { pattern = jsonencode({ data = { kind = ["keep"] } }) }
    }
    kinesis_stream_parameters {
      starting_position                  = "TRIM_HORIZON"
      batch_size                         = var.revision == "one" ? 2 : 3
      maximum_batching_window_in_seconds = 1
      maximum_retry_attempts             = 2
      maximum_record_age_in_seconds      = 300
      parallelization_factor             = 1
      dead_letter_config { arn = aws_sqs_queue.dead.arn }
    }
  }
  target_parameters {
    input_template = "{\"revision\":\"${var.revision}\",\"value\":<$.data.value>}"
  }
  tags = { Revision = var.revision }
}
resource "aws_pipes_pipe" "dynamodb" {
  name          = "local-dynamodb"
  description   = "Table events ${var.revision}"
  role_arn      = "arn:aws:iam::000000000000:role/pipes"
  source        = aws_dynamodb_table.source.stream_arn
  target        = aws_sqs_queue.target["dynamodb"].arn
  desired_state = "RUNNING"
  source_parameters {
    filter_criteria {
      filter { pattern = jsonencode({ dynamodb = { NewImage = { kind = { S = ["keep"] } } } }) }
    }
    dynamodb_stream_parameters {
      starting_position                  = "TRIM_HORIZON"
      batch_size                         = var.revision == "one" ? 2 : 3
      maximum_batching_window_in_seconds = 1
      maximum_retry_attempts             = 2
      maximum_record_age_in_seconds      = 300
      parallelization_factor             = 1
      dead_letter_config { arn = aws_sqs_queue.dead.arn }
    }
  }
  target_parameters {
    input_template = "{\"revision\":\"${var.revision}\",\"value\":<$.dynamodb.NewImage.pk.S>}"
  }
  tags = { Revision = var.revision }
}
output "kinesis" { value = aws_kinesis_stream.source.name }
output "dynamodb" { value = aws_dynamodb_table.source.name }
output "targets" { value = { for key, queue in aws_sqs_queue.target : key => queue.id } }
output "pipes" { value = { kinesis = aws_pipes_pipe.kinesis.name, dynamodb = aws_pipes_pipe.dynamodb.name } }
