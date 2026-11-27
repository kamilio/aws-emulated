terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "backend" { type = string }
variable "request_handling" { default = "CONVERT_TO_BINARY" }
variable "response_handling" { default = "CONVERT_TO_TEXT" }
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
  name               = "local-binary-http"
  binary_media_types = ["image/png"]
}
resource "aws_api_gateway_method" "binary" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  resource_id   = aws_api_gateway_rest_api.application.root_resource_id
  http_method   = "POST"
  authorization = "NONE"
}
resource "aws_api_gateway_integration" "binary" {
  rest_api_id             = aws_api_gateway_rest_api.application.id
  resource_id             = aws_api_gateway_rest_api.application.root_resource_id
  http_method             = aws_api_gateway_method.binary.http_method
  integration_http_method = "POST"
  uri                     = var.backend
  type                    = "HTTP"
  content_handling        = var.request_handling == "" ? null : var.request_handling
}
resource "aws_api_gateway_method_response" "binary" {
  rest_api_id         = aws_api_gateway_rest_api.application.id
  resource_id         = aws_api_gateway_rest_api.application.root_resource_id
  http_method         = aws_api_gateway_method.binary.http_method
  status_code         = "200"
  response_parameters = { "method.response.header.Content-Type" = false }
}
resource "aws_api_gateway_integration_response" "binary" {
  rest_api_id      = aws_api_gateway_rest_api.application.id
  resource_id      = aws_api_gateway_rest_api.application.root_resource_id
  http_method      = aws_api_gateway_method.binary.http_method
  status_code      = aws_api_gateway_method_response.binary.status_code
  content_handling = var.response_handling == "" ? null : var.response_handling
  response_parameters = {
    "method.response.header.Content-Type" = "integration.response.header.Content-Type"
  }
  depends_on = [aws_api_gateway_integration.binary]
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  triggers = {
    redeployment = sha1(jsonencode([aws_api_gateway_integration.binary.uri, aws_api_gateway_integration_response.binary.response_parameters, var.request_handling, var.response_handling]))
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
