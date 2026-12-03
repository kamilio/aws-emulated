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
variable "repository" { type = string }
variable "digest" { type = string }
variable "command" { default = "app.handler" }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ecr    = lookup(var.service_endpoints, "ecr", var.endpoint)
    lambda = lookup(var.service_endpoints, "lambda", var.endpoint)
    sts    = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
data "aws_ecr_repository" "app" { name = var.repository }
resource "aws_lambda_function" "app" {
  function_name = "terraform-image"
  package_type  = "Image"
  image_uri     = "${data.aws_ecr_repository.app.repository_url}@${var.digest}"
  role          = "arn:aws:iam::000000000000:role/test"
  memory_size   = 256
  timeout       = 5
  publish       = true
  image_config {
    command           = [var.command]
    working_directory = "/var/task"
  }
  environment { variables = { GREETING = var.environment } }
  tags = { Environment = var.environment }
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
output "version" { value = aws_lambda_function.app.version }
