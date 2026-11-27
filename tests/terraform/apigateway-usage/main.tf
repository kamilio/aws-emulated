terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "endpoint" { type = string }
variable "enabled" { default = true }
variable "limit" { default = 100 }
variable "burst" { default = 40 }
variable "method_burst" { default = 30 }
variable "label" { default = "first" }
variable "associated" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { apigateway = var.endpoint }
  default_tags { tags = { Project = "local-usage" } }
}
resource "aws_api_gateway_rest_api" "app" { name = "local-keys" }
resource "aws_api_gateway_method" "app" {
  rest_api_id      = aws_api_gateway_rest_api.app.id
  resource_id      = aws_api_gateway_rest_api.app.root_resource_id
  http_method      = "GET"
  authorization    = "NONE"
  api_key_required = true
}
resource "aws_api_gateway_integration" "app" {
  rest_api_id       = aws_api_gateway_rest_api.app.id
  resource_id       = aws_api_gateway_rest_api.app.root_resource_id
  http_method       = aws_api_gateway_method.app.http_method
  type              = "MOCK"
  request_templates = { "application/json" = jsonencode({ statusCode = 200 }) }
}
resource "aws_api_gateway_method_response" "app" {
  rest_api_id = aws_api_gateway_rest_api.app.id
  resource_id = aws_api_gateway_rest_api.app.root_resource_id
  http_method = aws_api_gateway_method.app.http_method
  status_code = "200"
}
resource "aws_api_gateway_integration_response" "app" {
  rest_api_id        = aws_api_gateway_rest_api.app.id
  resource_id        = aws_api_gateway_rest_api.app.root_resource_id
  http_method        = aws_api_gateway_method.app.http_method
  status_code        = aws_api_gateway_method_response.app.status_code
  response_templates = { "application/json" = "{\"keyId\":\"$context.identity.apiKeyId\"}" }
}
resource "aws_api_gateway_deployment" "app" {
  rest_api_id = aws_api_gateway_rest_api.app.id
  depends_on  = [aws_api_gateway_integration.app, aws_api_gateway_integration_response.app]
}
resource "aws_api_gateway_stage" "app" {
  rest_api_id   = aws_api_gateway_rest_api.app.id
  deployment_id = aws_api_gateway_deployment.app.id
  stage_name    = "prod"
}
resource "aws_api_gateway_api_key" "app" {
  name        = "local-${var.label}"
  description = "development ${var.label}"
  enabled     = var.enabled
  value       = "terraformLocalApiKey1234567890"
  tags        = { Label = var.label }
}
resource "aws_api_gateway_usage_plan" "app" {
  name        = "local-${var.label}"
  description = "development ${var.label}"
  dynamic "api_stages" {
    for_each = var.associated ? [1] : []
    content {
      api_id = aws_api_gateway_rest_api.app.id
      stage  = aws_api_gateway_stage.app.stage_name
      throttle {
        path        = "//GET"
        burst_limit = var.method_burst
        rate_limit  = 100
      }
    }
  }
  quota_settings {
    limit  = var.limit
    period = "DAY"
    offset = 0
  }
  throttle_settings {
    burst_limit = var.burst
    rate_limit  = 100
  }
  tags = { Label = var.label }
}
resource "aws_api_gateway_usage_plan_key" "app" {
  key_id        = aws_api_gateway_api_key.app.id
  key_type      = "API_KEY"
  usage_plan_id = aws_api_gateway_usage_plan.app.id
}
output "endpoint" { value = "${var.endpoint}/_aws/apigateway-rest/${aws_api_gateway_rest_api.app.id}/prod/" }
output "api" { value = aws_api_gateway_rest_api.app.id }
output "key" { value = aws_api_gateway_api_key.app.id }
output "value" {
  value     = aws_api_gateway_api_key.app.value
  sensitive = true
}
output "plan" { value = aws_api_gateway_usage_plan.app.id }
