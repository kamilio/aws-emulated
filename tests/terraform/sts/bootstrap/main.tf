terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" {
  type    = string
  default = "http://127.0.0.1:4566"
}
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
provider "aws" {
  region                  = "us-east-1"
  access_key              = "111222333444"
  secret_key              = "test"
  skip_metadata_api_check = true
  allowed_account_ids     = ["111222333444"]
  endpoints {
    iam = lookup(var.service_endpoints, "iam", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_iam_role" "app" {
  name                 = "rust-terraform-assumed-role"
  max_session_duration = 7200
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::000000000000:root" }
      Action    = ["sts:AssumeRole", "sts:TagSession", "sts:SetSourceIdentity"]
      Condition = {
        StringEquals = {
          "sts:ExternalId"      = "local-terraform"
          "aws:RequestTag/Team" = "local"
        }
        StringLike = { "sts:RoleSessionName" = "terraform-*" }
      }
    }]
  })
}
resource "aws_iam_role_policy" "app" {
  name = "local-queue-access"
  role = aws_iam_role.app.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sqs:*", Resource = "*" }]
  })
}
