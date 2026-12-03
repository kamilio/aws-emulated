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
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    apigateway = var.endpoint
    lambda     = lookup(var.service_endpoints, "lambda", var.endpoint)
    iam        = lookup(var.service_endpoints, "iam", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_iam_role" "function" {
  name               = "custom-gateway-function"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_lambda_function" "handler" {
  function_name    = "custom-gateway-handler"
  role             = aws_iam_role.function.arn
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  memory_size      = 256
  timeout          = 5
  publish          = true
  environment { variables = { ENVIRONMENT = var.environment } }
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.handler.function_name
  function_version = aws_lambda_function.handler.version
}
resource "aws_iam_role" "gateway" {
  name               = "custom-gateway-integration"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "apigateway.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_iam_role_policy" "invoke" {
  name   = "invoke-function"
  role   = aws_iam_role.gateway.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "lambda:InvokeFunction", Resource = aws_lambda_alias.live.arn }] })
}
resource "aws_api_gateway_rest_api" "application" { name = "custom-lambda-api" }
resource "aws_api_gateway_method" "invoke" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  resource_id   = aws_api_gateway_rest_api.application.root_resource_id
  http_method   = "POST"
  authorization = "NONE"
}
resource "aws_api_gateway_integration" "invoke" {
  rest_api_id             = aws_api_gateway_rest_api.application.id
  resource_id             = aws_api_gateway_rest_api.application.root_resource_id
  http_method             = aws_api_gateway_method.invoke.http_method
  type                    = "AWS"
  integration_http_method = "POST"
  uri                     = aws_lambda_alias.live.invoke_arn
  credentials             = aws_iam_role.gateway.arn
  passthrough_behavior    = "NEVER"
  request_templates = { "application/json" = <<-VTL
    {"value":$input.json("$.value"),"environment":"${var.environment}","fail":$input.json("$.fail")}
    VTL
  }
  depends_on = [aws_iam_role_policy.invoke]
}
resource "aws_api_gateway_method_response" "result" {
  for_each            = toset(["200", "422"])
  rest_api_id         = aws_api_gateway_rest_api.application.id
  resource_id         = aws_api_gateway_rest_api.application.root_resource_id
  http_method         = aws_api_gateway_method.invoke.http_method
  status_code         = each.key
  response_parameters = { "method.response.header.X-Version" = false }
}
resource "aws_api_gateway_integration_response" "result" {
  for_each            = { "200" = "", "422" = "Declined.*" }
  rest_api_id         = aws_api_gateway_rest_api.application.id
  resource_id         = aws_api_gateway_rest_api.application.root_resource_id
  http_method         = aws_api_gateway_method.invoke.http_method
  status_code         = aws_api_gateway_method_response.result[each.key].status_code
  selection_pattern   = each.value
  response_templates  = { "application/json" = each.key == "200" ? "$input.json('$')" : "{\"error\":$input.json('$.errorMessage')}" }
  response_parameters = { "method.response.header.X-Version" = "integration.response.header.x-amz-executed-version" }
  depends_on          = [aws_api_gateway_integration.invoke]
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  triggers    = { redeployment = sha1(jsonencode([aws_api_gateway_integration.invoke.request_templates, aws_api_gateway_integration_response.result])) }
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
output "alias" { value = aws_lambda_alias.live.arn }
output "version" { value = aws_lambda_function.handler.version }
output "endpoint" { value = "${var.endpoint}/_aws/apigateway-rest/${aws_api_gateway_rest_api.application.id}/${aws_api_gateway_stage.release.stage_name}/" }
