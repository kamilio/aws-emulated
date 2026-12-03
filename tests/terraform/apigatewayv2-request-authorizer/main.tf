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
variable "ttl" { default = 300 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    apigatewayv2 = var.endpoint
    lambda       = lookup(var.service_endpoints, "lambda", var.endpoint)
    sts          = lookup(var.service_endpoints, "sts", var.endpoint)
    iam          = lookup(var.service_endpoints, "iam", var.endpoint)
  }
}
resource "aws_iam_role" "function" {
  name               = "http-gateway-function"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_lambda_function" "auth" {
  function_name    = "terraform-request-authorizer"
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
resource "aws_apigatewayv2_api" "app" {
  name          = "request-authorized-application"
  protocol_type = "HTTP"
}
resource "aws_apigatewayv2_authorizer" "auth" {
  api_id                            = aws_apigatewayv2_api.app.id
  authorizer_type                   = "REQUEST"
  name                              = "request-auth"
  authorizer_uri                    = aws_lambda_alias.live.invoke_arn
  authorizer_payload_format_version = "2.0"
  enable_simple_responses           = true
  authorizer_result_ttl_in_seconds  = var.ttl
  identity_sources                  = ["$request.header.Authorization", "$context.routeKey"]
}
resource "aws_lambda_permission" "auth" {
  statement_id  = "AllowAuthorizer"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.auth.function_name
  qualifier     = aws_lambda_alias.live.name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.app.execution_arn}/authorizers/${aws_apigatewayv2_authorizer.auth.id}"
}
resource "aws_apigatewayv2_integration" "backend" {
  api_id             = aws_apigatewayv2_api.app.id
  integration_type   = "HTTP_PROXY"
  integration_method = "ANY"
  integration_uri    = var.backend
}
resource "aws_apigatewayv2_route" "app" {
  api_id             = aws_apigatewayv2_api.app.id
  route_key          = "GET /orders"
  target             = "integrations/${aws_apigatewayv2_integration.backend.id}"
  authorization_type = "CUSTOM"
  authorizer_id      = aws_apigatewayv2_authorizer.auth.id
}
resource "aws_apigatewayv2_stage" "app" {
  api_id      = aws_apigatewayv2_api.app.id
  name        = "$default"
  auto_deploy = true
}
output "api" { value = aws_apigatewayv2_api.app.id }
output "authorizer" { value = aws_apigatewayv2_authorizer.auth.id }
output "endpoint" { value = aws_apigatewayv2_api.app.api_endpoint }
