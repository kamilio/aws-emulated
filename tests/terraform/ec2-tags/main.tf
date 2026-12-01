terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}

variable "endpoint" { type = string }
variable "resource_id" { type = string }
variable "value" { default = "initial" }

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}

resource "aws_ec2_tag" "managed" {
  resource_id = var.resource_id
  key         = "managed"
  value       = var.value
}
