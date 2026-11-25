terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "backend" { type = string }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    apigatewayv2 = var.endpoint
    sts          = var.endpoint
  }
  default_tags { tags = { Project = "gateway" } }
}
resource "aws_apigatewayv2_api" "application" {
  name          = "application"
  protocol_type = "HTTP"
  description   = "Local application ${var.environment}"
  cors_configuration {
    allow_origins = ["https://application.example"]
    allow_methods = ["GET", "POST"]
    allow_headers = ["content-type"]
    max_age       = 60
  }
  tags = { Environment = var.environment }
}
resource "aws_apigatewayv2_integration" "backend" {
  api_id                 = aws_apigatewayv2_api.application.id
  integration_type       = "HTTP_PROXY"
  integration_method     = "ANY"
  integration_uri        = "${var.backend}/${var.environment}/{id}"
  payload_format_version = "1.0"
  timeout_milliseconds   = 1000
}
resource "aws_apigatewayv2_route" "order" {
  api_id    = aws_apigatewayv2_api.application.id
  route_key = "GET /orders/{id}"
  target    = "integrations/${aws_apigatewayv2_integration.backend.id}"
}
resource "aws_apigatewayv2_stage" "automatic" {
  api_id          = aws_apigatewayv2_api.application.id
  name            = "$default"
  auto_deploy     = true
  stage_variables = { Environment = var.environment }
  tags            = { Environment = var.environment }
}
resource "aws_apigatewayv2_deployment" "release" {
  api_id      = aws_apigatewayv2_api.application.id
  description = var.environment
  triggers = {
    configuration = sha1(jsonencode([aws_apigatewayv2_route.order.route_key, aws_apigatewayv2_route.order.target, aws_apigatewayv2_integration.backend.integration_uri]))
  }
  lifecycle { create_before_destroy = true }
}
resource "aws_apigatewayv2_stage" "release" {
  api_id        = aws_apigatewayv2_api.application.id
  name          = "release"
  deployment_id = aws_apigatewayv2_deployment.release.id
}
output "api" { value = aws_apigatewayv2_api.application.id }
output "endpoint" { value = aws_apigatewayv2_api.application.api_endpoint }
output "integration" { value = aws_apigatewayv2_integration.backend.id }
output "route" { value = aws_apigatewayv2_route.order.id }
output "deployment" { value = aws_apigatewayv2_deployment.release.id }

resource "aws_apigatewayv2_api" "quick" {
  name          = "quick-created"
  protocol_type = "HTTP"
  target        = "${var.backend}/quick/${var.environment}"
  route_key     = "GET /${var.environment}"
}
output "quick_endpoint" { value = aws_apigatewayv2_api.quick.api_endpoint }

resource "aws_apigatewayv2_api" "definition" {
  name             = "definition-application"
  version          = "1.0"
  protocol_type    = "HTTP"
  fail_on_warnings = true
  body = jsonencode({
    openapi = "3.0.1"
    info    = { title = "definition-application", version = "1.0" }
    paths = {
      "/spec/{id}" = {
        get = {
          responses = { "200" = { description = "OK" } }
          "x-amazon-apigateway-integration" = {
            type                 = "http_proxy"
            httpMethod           = "ANY"
            uri                  = "${var.backend}/definition/${var.environment}/{id}"
            payloadFormatVersion = "1.0"
          }
        }
      }
    }
  })
  cors_configuration {
    allow_origins = ["https://definition.example"]
    allow_methods = ["GET"]
  }
  tags = { Environment = var.environment }
}
resource "aws_apigatewayv2_stage" "definition" {
  api_id      = aws_apigatewayv2_api.definition.id
  name        = "$default"
  auto_deploy = true
}
output "definition_endpoint" { value = aws_apigatewayv2_api.definition.api_endpoint }
