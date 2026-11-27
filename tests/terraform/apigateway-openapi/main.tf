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
  default_tags { tags = { Project = "rest-openapi" } }
}
resource "aws_api_gateway_rest_api" "application" {
  name               = "configured-name"
  description        = "Configured ${var.environment}"
  binary_media_types = ["image/png"]
  endpoint_configuration { types = ["REGIONAL"] }
  tags = { Environment = var.environment }
  body = yamlencode({
    openapi                                = "3.0.1"
    info                                   = { title = "imported-name", version = "1.0", description = "Imported description" }
    x-amazon-apigateway-binary-media-types = ["application/octet-stream"]
    paths = {
      "/{proxy+}" = {
        parameters = [{ name = "proxy", in = "path", required = true, schema = { type = "string" } }]
        x-amazon-apigateway-any-method = {
          responses = { "201" = { description = "Created" } }
          x-amazon-apigateway-integration = {
            type              = "http_proxy"
            httpMethod        = "ANY"
            uri               = "${var.backend}/${var.environment}/{proxy}"
            requestParameters = { "integration.request.path.proxy" = "method.request.path.proxy" }
          }
        }
      }
    }
  })
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  triggers    = { redeployment = sha1(aws_api_gateway_rest_api.application.body) }
  lifecycle { create_before_destroy = true }
}
resource "aws_api_gateway_stage" "release" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  deployment_id = aws_api_gateway_deployment.release.id
  stage_name    = "release"
}
data "aws_api_gateway_resource" "proxy" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  path        = "/{proxy+}"
}
output "api" { value = aws_api_gateway_rest_api.application.id }
output "resource" { value = data.aws_api_gateway_resource.proxy.id }
output "deployment" { value = aws_api_gateway_deployment.release.id }
output "endpoint" { value = "${var.endpoint}/_aws/apigateway-rest/${aws_api_gateway_rest_api.application.id}/release" }
