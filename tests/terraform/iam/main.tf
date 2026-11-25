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
variable "description" {
  type    = string
  default = "Local application role"
}
variable "action" {
  type    = string
  default = "s3:GetObject"
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
data "aws_iam_policy" "logs" {
  arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}
resource "aws_iam_role" "app" {
  name                 = "rust-terraform-app-role"
  path                 = "/application/"
  description          = var.description
  max_session_duration = 7200
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = { Service = "app" }
}
resource "aws_iam_policy" "app" {
  name = "rust-terraform-app-policy"
  path = "/application/"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = var.action
      Resource = "arn:aws:s3:::application/path+with space/*"
    }]
  })
}
resource "aws_iam_role_policy_attachment" "app" {
  role       = aws_iam_role.app.name
  policy_arn = aws_iam_policy.app.arn
}
resource "aws_iam_role_policy_attachment" "logs" {
  role       = aws_iam_role.app.name
  policy_arn = data.aws_iam_policy.logs.arn
}
resource "aws_iam_role_policy" "inline" {
  name   = "inline-app"
  role   = aws_iam_role.app.id
  policy = aws_iam_policy.app.policy
}
resource "aws_iam_instance_profile" "app" {
  name = "rust-terraform-profile"
  path = "/application/"
  role = aws_iam_role.app.name
}
resource "aws_iam_user" "app" {
  name = "rust-terraform-developer"
  path = "/application/"
}
resource "aws_iam_group" "app" {
  name = "rust-terraform-developers"
  path = "/application/"
}
resource "aws_iam_group_membership" "app" {
  name  = "application-developers"
  group = aws_iam_group.app.name
  users = [aws_iam_user.app.name]
}
resource "aws_iam_access_key" "app" {
  user = aws_iam_user.app.name
}
output "role_arn" { value = aws_iam_role.app.arn }
output "policy_arn" { value = aws_iam_policy.app.arn }
output "profile_arn" { value = aws_iam_instance_profile.app.arn }
