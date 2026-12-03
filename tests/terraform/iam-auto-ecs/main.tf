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
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    iam = lookup(var.service_endpoints, "iam", var.endpoint)
    ecs = var.endpoint
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_ecs_cluster" "app" {
  name = "automatic-role"
  tags = { Environment = var.environment }
}
data "aws_iam_role" "service" {
  name       = "AWSServiceRoleForECS"
  depends_on = [aws_ecs_cluster.app]
}
output "role_arn" { value = data.aws_iam_role.service.arn }
output "role_id" { value = data.aws_iam_role.service.unique_id }
