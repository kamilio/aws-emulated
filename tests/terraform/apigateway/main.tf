terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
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
  endpoints { apigateway = var.endpoint }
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
  rest_api_id   = aws_api_gateway_rest_api.application.id
  resource_id   = aws_api_gateway_resource.proxy.id
  http_method   = "ANY"
  authorization = "NONE"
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
    "integration.request.path.proxy" = "method.request.path.proxy"
  }
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  description = var.environment
  triggers = {
    redeployment = sha1(jsonencode([aws_api_gateway_resource.proxy.path, aws_api_gateway_method.proxy.http_method, aws_api_gateway_integration.backend.uri]))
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
