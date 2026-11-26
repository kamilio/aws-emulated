terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "backend" { type = string }
variable "include_write" { default = false }
variable "token_minutes" { default = 5 }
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
resource "aws_cognito_user_pool" "app" { name = "machine-application" }
resource "aws_cognito_resource_server" "orders" {
  user_pool_id = aws_cognito_user_pool.app.id
  identifier   = "https://orders.local"
  name         = "Order service"
  scope {
    scope_name        = "read"
    scope_description = "Read orders"
  }
  dynamic "scope" {
    for_each = var.include_write ? [true] : []
    content {
      scope_name        = "write"
      scope_description = "Write orders"
    }
  }
}
resource "aws_cognito_user_pool_client" "worker" {
  name                                 = "worker"
  user_pool_id                         = aws_cognito_user_pool.app.id
  generate_secret                      = true
  allowed_oauth_flows_user_pool_client = true
  allowed_oauth_flows                  = ["client_credentials"]
  allowed_oauth_scopes                 = aws_cognito_resource_server.orders.scope_identifiers
  access_token_validity                = var.token_minutes
  token_validity_units { access_token = "minutes" }
}
module "gateway" {
  source   = "../apigatewayv2-jwt"
  endpoint = var.endpoint
  backend  = var.backend
  issuer   = "https://${aws_cognito_user_pool.app.endpoint}"
  audience = aws_cognito_user_pool_client.worker.id
  scopes   = ["${aws_cognito_resource_server.orders.identifier}/read"]
}
output "pool" { value = aws_cognito_user_pool.app.id }
output "resource" { value = aws_cognito_resource_server.orders.id }
output "client" { value = aws_cognito_user_pool_client.worker.id }
output "secret" {
  value     = aws_cognito_user_pool_client.worker.client_secret
  sensitive = true
}
output "endpoint" { value = module.gateway.endpoint }
