terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}
variable "value" {
  type    = string
  default = "development"
}
variable "enable_kms" {
  type    = bool
  default = false
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ssm = lookup(var.service_endpoints, "ssm", var.endpoint)
    kms = lookup(var.service_endpoints, "kms", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_kms_key" "app" {
  count                   = var.enable_kms ? 1 : 0
  description             = "Parameter Store encryption"
  deletion_window_in_days = 7
}
resource "aws_ssm_parameter" "app" {
  name            = "/rust-terraform/config/environment"
  type            = "String"
  value           = var.value
  description     = "Local application environment"
  allowed_pattern = "[a-z]+"
  tags            = { Team = var.value }
}
resource "aws_ssm_parameter" "services" {
  name  = "/rust-terraform/config/services"
  type  = "StringList"
  value = "sqs,s3,kafka"
}
resource "aws_ssm_parameter" "password" {
  count  = var.enable_kms ? 1 : 0
  name   = "/rust-terraform/secret/password"
  type   = "SecureString"
  key_id = aws_kms_key.app[0].arn
  value  = "${var.value}-local-password"
}
resource "aws_ssm_parameter" "default_password" {
  count = var.enable_kms ? 1 : 0
  name  = "/rust-terraform/secret/default-password"
  type  = "SecureString"
  value = "${var.value}-default-key-password"
}
data "aws_kms_alias" "ssm" {
  count      = var.enable_kms ? 1 : 0
  name       = "alias/aws/ssm"
  depends_on = [aws_ssm_parameter.default_password]
}
data "aws_ssm_parameter" "app" {
  name       = aws_ssm_parameter.app.name
  depends_on = [aws_ssm_parameter.app]
}
data "aws_ssm_parameters_by_path" "config" {
  path            = "/rust-terraform/config"
  recursive       = true
  with_decryption = true
  depends_on      = [aws_ssm_parameter.app, aws_ssm_parameter.services]
}
output "parameter_arn" { value = aws_ssm_parameter.app.arn }
output "names" { value = data.aws_ssm_parameters_by_path.config.names }
output "parameter_value" {
  value     = data.aws_ssm_parameter.app.value
  sensitive = true
}
