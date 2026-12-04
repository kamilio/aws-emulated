terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "desired_value" { default = 7 }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    servicequotas = local.endpoints.servicequotas
    sts           = local.endpoints.sts
  }
}
data "aws_servicequotas_service" "ec2" {
  service_name = "Amazon Elastic Compute Cloud (Amazon EC2)"
}
data "aws_servicequotas_service_quota" "standard" {
  service_code = data.aws_servicequotas_service.ec2.service_code
  quota_name   = "Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances"
}
resource "aws_servicequotas_service_quota" "standard" {
  service_code = data.aws_servicequotas_service.ec2.service_code
  quota_code   = data.aws_servicequotas_service_quota.standard.quota_code
  value        = var.desired_value
}
output "quota" {
  value = {
    applied_value = data.aws_servicequotas_service_quota.standard.value
    default_value = data.aws_servicequotas_service_quota.standard.default_value
    managed_value = aws_servicequotas_service_quota.standard.value
    request_id    = aws_servicequotas_service_quota.standard.request_id
    status        = aws_servicequotas_service_quota.standard.request_status
  }
}
