terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "description" { default = "Local service role" }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { iam = var.endpoint }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_iam_service_linked_role" "autoscaling" {
  aws_service_name = "autoscaling.amazonaws.com"
  custom_suffix    = "terraform"
  description      = var.description
  tags             = { Environment = var.environment }
}
resource "aws_iam_service_linked_role" "ecs" {
  aws_service_name = "ecs.amazonaws.com"
  description      = var.description
  tags             = { Environment = var.environment }
}
data "aws_iam_role" "autoscaling" { name = aws_iam_service_linked_role.autoscaling.name }
output "autoscaling_arn" { value = data.aws_iam_role.autoscaling.arn }
output "ecs_arn" { value = aws_iam_service_linked_role.ecs.arn }
