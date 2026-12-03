terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "backend" { type = string }
variable "issuer" { type = string }
variable "audience" { default = "application" }
variable "scopes" { default = ["orders.read"] }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    apigatewayv2 = var.endpoint
    sts          = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_apigatewayv2_api" "app" {
  name          = "protected-application"
  protocol_type = "HTTP"
}
resource "aws_apigatewayv2_authorizer" "jwt" {
  api_id           = aws_apigatewayv2_api.app.id
  authorizer_type  = "JWT"
  identity_sources = ["$request.header.Authorization"]
  name             = "identity-provider"
  jwt_configuration {
    audience = [var.audience]
    issuer   = var.issuer
  }
}
resource "aws_apigatewayv2_integration" "backend" {
  api_id             = aws_apigatewayv2_api.app.id
  integration_type   = "HTTP_PROXY"
  integration_method = "ANY"
  integration_uri    = var.backend
}
resource "aws_apigatewayv2_route" "app" {
  api_id               = aws_apigatewayv2_api.app.id
  route_key            = "GET /orders"
  target               = "integrations/${aws_apigatewayv2_integration.backend.id}"
  authorization_type   = "JWT"
  authorizer_id        = aws_apigatewayv2_authorizer.jwt.id
  authorization_scopes = var.scopes
}
resource "aws_apigatewayv2_stage" "app" {
  api_id      = aws_apigatewayv2_api.app.id
  name        = "$default"
  auto_deploy = true
}
output "api" { value = aws_apigatewayv2_api.app.id }
output "authorizer" { value = aws_apigatewayv2_authorizer.jwt.id }
output "endpoint" { value = aws_apigatewayv2_api.app.api_endpoint }
