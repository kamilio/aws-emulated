terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "backend" { type = string }
variable "callback" { type = string }
variable "read_scope" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cognitoidp = var.endpoint
    sts        = var.endpoint
  }
}
resource "aws_cognito_user_pool" "app" { name = "browser-application" }
resource "aws_cognito_user_pool_domain" "app" {
  user_pool_id = aws_cognito_user_pool.app.id
  domain       = "browser-application"
}
resource "aws_cognito_resource_server" "orders" {
  user_pool_id = aws_cognito_user_pool.app.id
  identifier   = "orders"
  name         = "Order service"
  scope {
    scope_name        = "read"
    scope_description = "Read orders"
  }
}
resource "aws_cognito_user_pool_client" "app" {
  name                                 = "browser"
  user_pool_id                         = aws_cognito_user_pool.app.id
  generate_secret                      = false
  allowed_oauth_flows_user_pool_client = true
  allowed_oauth_flows                  = ["code"]
  allowed_oauth_scopes                 = concat(["openid", "email"], var.read_scope ? ["${aws_cognito_resource_server.orders.identifier}/read"] : [])
  callback_urls                        = [var.callback]
  logout_urls                          = [var.backend]
  explicit_auth_flows                  = ["ALLOW_REFRESH_TOKEN_AUTH"]
  enable_token_revocation              = true
  read_attributes                      = ["email"]
}
resource "aws_cognito_user" "developer" {
  user_pool_id   = aws_cognito_user_pool.app.id
  username       = "developer"
  message_action = "SUPPRESS"
  password       = "Local-Password-123!"
  attributes = {
    email          = "developer@example.com"
    email_verified = "true"
  }
}
module "gateway" {
  source   = "../apigatewayv2-jwt"
  endpoint = var.endpoint
  backend  = var.backend
  issuer   = "https://${aws_cognito_user_pool.app.endpoint}"
  audience = aws_cognito_user_pool_client.app.id
  scopes   = ["${aws_cognito_resource_server.orders.identifier}/read"]
}
output "pool" { value = aws_cognito_user_pool.app.id }
output "client" { value = aws_cognito_user_pool_client.app.id }
output "endpoint" { value = module.gateway.endpoint }
