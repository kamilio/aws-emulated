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
variable "authorizer_type" { default = "TOKEN" }
variable "ttl" { default = 300 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    apigateway = var.endpoint
    iam        = lookup(var.service_endpoints, "iam", var.endpoint)
    lambda     = lookup(var.service_endpoints, "lambda", var.endpoint)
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
  rest_api_id   = aws_api_gateway_rest_api.application.id
  resource_id   = aws_api_gateway_resource.proxy.id
  http_method   = "ANY"
  authorization = "CUSTOM"
  authorizer_id = aws_api_gateway_authorizer.auth.id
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
    "integration.request.path.proxy"         = "method.request.path.proxy"
    "integration.request.header.X-Principal" = "context.authorizer.principalId"
    "integration.request.header.X-Number"    = "context.authorizer.number"
  }
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  description = var.environment
  triggers = {
    redeployment = sha1(jsonencode([aws_api_gateway_resource.proxy.path, aws_api_gateway_method.proxy.http_method, aws_api_gateway_integration.backend.uri, aws_api_gateway_authorizer.auth.type, aws_api_gateway_authorizer.auth.authorizer_result_ttl_in_seconds]))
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

resource "aws_iam_role" "function" {
  name               = "rest-authorizer-function"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_lambda_function" "auth" {
  function_name    = "terraform-rest-authorizer"
  role             = aws_iam_role.function.arn
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  timeout          = 10
  memory_size      = 256
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.auth.function_name
  function_version = aws_lambda_function.auth.version
}
resource "aws_api_gateway_authorizer" "auth" {
  rest_api_id                      = aws_api_gateway_rest_api.application.id
  name                             = "local-${var.authorizer_type}-authorizer"
  type                             = var.authorizer_type
  authorizer_uri                   = aws_lambda_alias.live.invoke_arn
  authorizer_result_ttl_in_seconds = var.ttl
  identity_source                  = var.authorizer_type == "TOKEN" ? "method.request.header.Authorization" : "method.request.header.Authorization,context.resourcePath"
}
resource "aws_lambda_permission" "auth" {
  statement_id  = "AllowAuthorizer"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.auth.function_name
  qualifier     = aws_lambda_alias.live.name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_api_gateway_rest_api.application.execution_arn}/authorizers/${aws_api_gateway_authorizer.auth.id}"
}
output "authorizer" { value = aws_api_gateway_authorizer.auth.id }
