terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
variable "audience" { default = "application" }
variable "thumbprint" { default = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }
variable "issuer_path" { default = "Project" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { iam = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_iam_openid_connect_provider" "identity" {
  url             = "https://issuer.example/${var.issuer_path}"
  client_id_list  = [var.audience, "worker"]
  thumbprint_list = [var.thumbprint]
  tags           = { Stage = var.label }
}
data "aws_iam_openid_connect_provider" "identity" {
  arn = aws_iam_openid_connect_provider.identity.arn
}
output "arn" { value = data.aws_iam_openid_connect_provider.identity.arn }
output "clients" { value = data.aws_iam_openid_connect_provider.identity.client_id_list }
output "url" { value = data.aws_iam_openid_connect_provider.identity.url }
