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
variable "token_minutes" { default = 60 }
variable "extra_schema" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cognitoidp = lookup(var.service_endpoints, "cognito-idp", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cognito_user_pool" "app" {
  name                = "local-application"
  deletion_protection = "INACTIVE"
  mfa_configuration   = "OFF"
  username_configuration { case_sensitive = false }
  password_policy {
    minimum_length                   = 12
    require_lowercase                = true
    require_uppercase                = true
    require_numbers                  = true
    require_symbols                  = true
    temporary_password_validity_days = 7
  }
  admin_create_user_config { allow_admin_create_user_only = true }
  schema {
    name                = "email"
    attribute_data_type = "String"
    mutable             = true
    required            = true
    string_attribute_constraints {
      min_length = 1
      max_length = 2048
    }
  }
  schema {
    name                = "tenant"
    attribute_data_type = "String"
    mutable             = true
    required            = false
    string_attribute_constraints {
      min_length = 1
      max_length = 100
    }
  }
  dynamic "schema" {
    for_each = var.extra_schema ? [true] : []
    content {
      name                = "department"
      attribute_data_type = "String"
      mutable             = true
      required            = false
      string_attribute_constraints {
        min_length = 1
        max_length = 64
      }
    }
  }
  tags = { Environment = var.environment }
}
resource "aws_cognito_user_pool_client" "app" {
  name                          = "local-web"
  user_pool_id                  = aws_cognito_user_pool.app.id
  generate_secret               = true
  explicit_auth_flows           = ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
  prevent_user_existence_errors = "ENABLED"
  enable_token_revocation       = true
  access_token_validity         = var.token_minutes
  id_token_validity             = var.token_minutes
  refresh_token_validity        = 30
  token_validity_units {
    access_token  = "minutes"
    id_token      = "minutes"
    refresh_token = "days"
  }
  read_attributes  = ["email", "email_verified", "custom:tenant"]
  write_attributes = ["email", "custom:tenant"]
}
output "pool" { value = aws_cognito_user_pool.app.id }
output "client" { value = aws_cognito_user_pool_client.app.id }
output "client_secret" {
  value     = aws_cognito_user_pool_client.app.client_secret
  sensitive = true
}
resource "aws_cognito_user" "developer" {
  user_pool_id   = aws_cognito_user_pool.app.id
  username       = "developer"
  message_action = "SUPPRESS"
  password       = "Local-Password-123!"
  attributes = {
    email          = "developer@example.com"
    email_verified = "true"
    tenant         = var.environment
  }
}
resource "aws_cognito_user_group" "developers" {
  user_pool_id = aws_cognito_user_pool.app.id
  name         = "developers"
  description  = "${var.environment} developers"
  precedence   = var.environment == "development" ? 5 : 2
  role_arn     = "arn:aws:iam::123456789012:role/${var.environment}-developer"
}
resource "aws_cognito_user_in_group" "developer" {
  user_pool_id = aws_cognito_user_pool.app.id
  group_name   = aws_cognito_user_group.developers.name
  username     = aws_cognito_user.developer.username
}
output "membership" { value = aws_cognito_user_in_group.developer.id }
output "endpoint" { value = aws_cognito_user_pool.app.endpoint }
variable "login_version" { default = 1 }
resource "aws_cognito_user_pool_domain" "app" {
  user_pool_id          = aws_cognito_user_pool.app.id
  domain                = "local-identity"
  managed_login_version = var.login_version
}
output "domain" { value = aws_cognito_user_pool_domain.app.domain }
