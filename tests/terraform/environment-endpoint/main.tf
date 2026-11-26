terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}

variable "name" { type = string }
variable "label" { default = "initial" }

# Endpoint and credentials come from the environment, as with an existing configuration.
provider "aws" {
  region = "us-east-1"
  default_tags { tags = { Environment = "local" } }
}

data "aws_caller_identity" "current" {}

resource "aws_s3_bucket" "app" {
  bucket = var.name
  tags   = var.label == "initial" ? { Name = var.label, Remove = "later" } : { Name = var.label }
}

resource "aws_s3_object" "config" {
  bucket  = aws_s3_bucket.app.id
  key     = "config.txt"
  content = var.label
}

resource "aws_sqs_queue" "jobs" {
  name = var.name
  tags = { Name = var.label }
}

resource "aws_vpc" "app" {
  cidr_block = "10.109.0.0/16"
  tags       = { Name = var.label }
}

output "account" { value = data.aws_caller_identity.current.account_id }
output "bucket" { value = aws_s3_bucket.app.id }
output "queue" { value = aws_sqs_queue.jobs.id }
output "vpc" { value = aws_vpc.app.id }
