terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "origin" { default = "*" }
variable "message" { default = "first" }
variable "pattern" { default = "" }
variable "convert" { default = true }
variable "minimum_compression_size" {
  type    = number
  default = 0
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { apigateway = var.endpoint }
}
resource "aws_api_gateway_rest_api" "application" {
  name                     = "local-mock-cors"
  minimum_compression_size = var.minimum_compression_size
  binary_media_types       = var.convert ? ["*/*"] : []
}
resource "aws_api_gateway_method" "cors" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  resource_id   = aws_api_gateway_rest_api.application.root_resource_id
  http_method   = "OPTIONS"
  authorization = "NONE"
}
resource "aws_api_gateway_integration" "cors" {
  rest_api_id          = aws_api_gateway_rest_api.application.id
  resource_id          = aws_api_gateway_rest_api.application.root_resource_id
  http_method          = aws_api_gateway_method.cors.http_method
  type                 = "MOCK"
  content_handling     = var.convert ? "CONVERT_TO_TEXT" : null
  passthrough_behavior = "NEVER"
  request_templates    = { "application/json" = jsonencode({ statusCode = 200, message = var.message }) }
}
resource "aws_api_gateway_method_response" "cors" {
  rest_api_id         = aws_api_gateway_rest_api.application.id
  resource_id         = aws_api_gateway_rest_api.application.root_resource_id
  http_method         = aws_api_gateway_method.cors.http_method
  status_code         = "200"
  response_parameters = { "method.response.header.Access-Control-Allow-Origin" = false }
}
resource "aws_api_gateway_integration_response" "cors" {
  rest_api_id       = aws_api_gateway_rest_api.application.id
  resource_id       = aws_api_gateway_rest_api.application.root_resource_id
  http_method       = aws_api_gateway_method.cors.http_method
  status_code       = aws_api_gateway_method_response.cors.status_code
  selection_pattern = var.pattern
  content_handling  = var.convert ? "CONVERT_TO_TEXT" : null
  response_parameters = {
    "method.response.header.Access-Control-Allow-Origin" = "'${var.origin}'"
  }
  response_templates = { "application/json" = "$input.json('$.message')" }
  depends_on         = [aws_api_gateway_integration.cors]
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  triggers = {
    redeployment = sha1(jsonencode([aws_api_gateway_integration.cors.request_templates, aws_api_gateway_integration_response.cors.response_parameters, aws_api_gateway_integration_response.cors.response_templates, var.pattern, var.convert, var.minimum_compression_size]))
  }
  lifecycle { create_before_destroy = true }
}
resource "aws_api_gateway_stage" "release" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  deployment_id = aws_api_gateway_deployment.release.id
  stage_name    = "release"
}
output "api" { value = aws_api_gateway_rest_api.application.id }
output "resource" { value = aws_api_gateway_rest_api.application.root_resource_id }
output "deployment" { value = aws_api_gateway_deployment.release.id }
output "endpoint" { value = "${var.endpoint}/_aws/apigateway-rest/${aws_api_gateway_rest_api.application.id}/${aws_api_gateway_stage.release.stage_name}/" }
