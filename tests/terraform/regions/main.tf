terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "pattern" { default = "us-east-*" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}
provider "aws" {
  alias                       = "china"
  region                      = "cn-north-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}
provider "aws" {
  alias                       = "govcloud"
  region                      = "us-gov-west-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}
data "aws_regions" "selected" {
  filter {
    name   = "region-name"
    values = [var.pattern]
  }
  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"]
  }
}
data "aws_regions" "enabled" {}
data "aws_regions" "all" { all_regions = true }
data "aws_regions" "endpoint" {
  filter {
    name   = "endpoint"
    values = ["ec2.eu-west-1.amazonaws.com"]
  }
}
data "aws_regions" "china" { provider = aws.china }
data "aws_regions" "govcloud" { provider = aws.govcloud }
output "selected" { value = data.aws_regions.selected.names }
output "all_enabled" { value = data.aws_regions.enabled.names == data.aws_regions.all.names }
output "endpoint" { value = data.aws_regions.endpoint.names }
output "china" { value = data.aws_regions.china.names }
output "govcloud" { value = data.aws_regions.govcloud.names }
