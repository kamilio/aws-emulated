terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "mutability" { default = "MUTABLE" }
variable "keep_images" {
  type    = number
  default = 10
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ecr = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_ecr_repository" "app" {
  name                 = "app/backend"
  force_delete         = true
  image_tag_mutability = var.mutability
  image_scanning_configuration { scan_on_push = true }
  encryption_configuration { encryption_type = "AES256" }
  tags = { Environment = var.environment }
}
resource "aws_ecr_repository_policy" "app" {
  repository = aws_ecr_repository.app.name
  policy     = jsonencode({ Version = "2012-10-17", Statement = [{ Sid = "ReadImages", Effect = "Allow", Principal = { AWS = "arn:aws:iam::000000000000:root" }, Action = ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"] }] })
}
data "aws_ecr_repository" "app" { name = aws_ecr_repository.app.name }
output "repository_url" { value = data.aws_ecr_repository.app.repository_url }

resource "aws_ecr_lifecycle_policy" "app" {
  repository = aws_ecr_repository.app.name
  policy     = jsonencode({ rules = [{ rulePriority = 1, description = "Keep recent images", selection = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = var.keep_images }, action = { type = "expire" } }] })
}
