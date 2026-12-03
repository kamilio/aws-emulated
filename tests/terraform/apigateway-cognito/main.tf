terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "backend" { type = string }
variable "environment" { default = "development" }
variable "scopes" {
  type    = set(string)
  default = []
}
variable "include_second" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    apigateway = var.endpoint
    cognitoidp = lookup(var.service_endpoints, "cognito-idp", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { Project = "rest-gateway" } }
}
resource "aws_api_gateway_rest_api" "application" {
  name        = "local-rest-api"
  description = "Local application ${var.environment}"
  endpoint_configuration { types = ["REGIONAL"] }
  tags = { Environment = var.environment }
}
resource "aws_api_gateway_resource" "proxy" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  parent_id   = aws_api_gateway_rest_api.application.root_resource_id
  path_part   = "{proxy+}"
}
resource "aws_api_gateway_method" "proxy" {
  rest_api_id          = aws_api_gateway_rest_api.application.id
  resource_id          = aws_api_gateway_resource.proxy.id
  http_method          = "ANY"
  authorization        = "COGNITO_USER_POOLS"
  authorizer_id        = aws_api_gateway_authorizer.identity.id
  authorization_scopes = var.scopes
  request_parameters = {
    "method.request.path.proxy" = true
  }
}
resource "aws_api_gateway_integration" "backend" {
  rest_api_id             = aws_api_gateway_rest_api.application.id
  resource_id             = aws_api_gateway_resource.proxy.id
  http_method             = aws_api_gateway_method.proxy.http_method
  type                    = "HTTP_PROXY"
  integration_http_method = "ANY"
  uri                     = "${var.backend}/${var.environment}/{proxy}"
  timeout_milliseconds    = 2000
  request_parameters = {
    "integration.request.path.proxy"      = "method.request.path.proxy"
    "integration.request.header.X-User"   = "context.authorizer.claims.sub"
    "integration.request.header.X-Client" = "context.authorizer.claims.client_id"
  }
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  description = var.environment
  triggers = {
    redeployment = sha1(jsonencode([aws_api_gateway_resource.proxy.path, aws_api_gateway_method.proxy.http_method, aws_api_gateway_integration.backend.uri, var.scopes, aws_api_gateway_authorizer.identity.provider_arns]))
  }
  lifecycle { create_before_destroy = true }
}
resource "aws_api_gateway_stage" "release" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  deployment_id = aws_api_gateway_deployment.release.id
  stage_name    = "release"
  description   = var.environment
  variables     = { Environment = var.environment }
  tags          = { Environment = var.environment }
}
data "aws_api_gateway_rest_api" "application" { name = aws_api_gateway_rest_api.application.name }
data "aws_api_gateway_resource" "proxy" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  path        = aws_api_gateway_resource.proxy.path
}
output "api" { value = aws_api_gateway_rest_api.application.id }
output "resource" { value = aws_api_gateway_resource.proxy.id }
output "deployment" { value = aws_api_gateway_deployment.release.id }
output "discovered_api" { value = data.aws_api_gateway_rest_api.application.id }
output "discovered_resource" { value = data.aws_api_gateway_resource.proxy.id }
output "endpoint" { value = "${var.endpoint}/_aws/apigateway-rest/${aws_api_gateway_rest_api.application.id}/${aws_api_gateway_stage.release.stage_name}" }

resource "aws_cognito_user_pool" "identity" {
  for_each            = toset(["primary", "secondary"])
  name                = "local-rest-${each.key}"
  deletion_protection = "INACTIVE"
  mfa_configuration   = "OFF"
}
resource "aws_cognito_user_pool_client" "identity" {
  for_each            = aws_cognito_user_pool.identity
  user_pool_id        = each.value.id
  name                = "local-client"
  explicit_auth_flows = ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
  generate_secret     = false
}
resource "aws_cognito_user" "developer" {
  for_each       = aws_cognito_user_pool.identity
  user_pool_id   = each.value.id
  username       = "developer"
  message_action = "SUPPRESS"
  password       = "Local-Password-123!"
  attributes     = { email = "developer@example.com" }
}
resource "aws_api_gateway_authorizer" "identity" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  name          = "identity"
  type          = "COGNITO_USER_POOLS"
  provider_arns = concat([aws_cognito_user_pool.identity["primary"].arn], var.include_second ? [aws_cognito_user_pool.identity["secondary"].arn] : [])
}
output "authorizer" { value = aws_api_gateway_authorizer.identity.id }
output "clients" { value = { for name, app in aws_cognito_user_pool_client.identity : name => app.id } }
output "pools" { value = { for name, pool in aws_cognito_user_pool.identity : name => pool.id } }
