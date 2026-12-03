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
variable "secondary" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    apigateway = lookup(var.service_endpoints, "apigateway", var.endpoint)
    sqs        = lookup(var.service_endpoints, "sqs", var.endpoint)
    iam        = lookup(var.service_endpoints, "iam", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_partition" "current" {}
resource "aws_sqs_queue" "messages" {
  for_each   = toset(["primary", "secondary"])
  name       = "gateway-${each.key}.fifo"
  fifo_queue = true
  tags       = { Environment = var.environment }
}
resource "aws_iam_role" "gateway" {
  name               = "local-api-sqs"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "apigateway.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_iam_role_policy" "send" {
  name   = "send-messages"
  role   = aws_iam_role.gateway.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sqs:SendMessage", Resource = [for queue in aws_sqs_queue.messages : queue.arn] }] })
}
resource "aws_api_gateway_rest_api" "application" { name = "local-queue-api" }
resource "aws_api_gateway_method" "send" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  resource_id   = aws_api_gateway_rest_api.application.root_resource_id
  http_method   = "POST"
  authorization = "NONE"
}
resource "aws_api_gateway_integration" "send" {
  rest_api_id             = aws_api_gateway_rest_api.application.id
  resource_id             = aws_api_gateway_rest_api.application.root_resource_id
  http_method             = aws_api_gateway_method.send.http_method
  integration_http_method = "POST"
  type                    = "AWS"
  credentials             = aws_iam_role.gateway.arn
  uri                     = "arn:${data.aws_partition.current.partition}:apigateway:${data.aws_region.current.name}:sqs:path/${data.aws_caller_identity.current.account_id}/${aws_sqs_queue.messages[var.secondary ? "secondary" : "primary"].name}"
  passthrough_behavior    = "NEVER"
  request_parameters      = { "integration.request.header.Content-Type" = "'application/x-www-form-urlencoded'" }
  request_templates       = { "application/json" = "Action=SendMessage&MessageBody=$util.urlEncode($input.body)&MessageGroupId=local&MessageDeduplicationId=$context.requestId&MessageAttribute.1.Name=environment&MessageAttribute.1.Value.DataType=String&MessageAttribute.1.Value.StringValue=${var.environment}" }
  depends_on              = [aws_iam_role_policy.send]
}
resource "aws_api_gateway_method_response" "accepted" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  resource_id = aws_api_gateway_rest_api.application.root_resource_id
  http_method = aws_api_gateway_method.send.http_method
  status_code = "202"
}
resource "aws_api_gateway_integration_response" "accepted" {
  rest_api_id        = aws_api_gateway_rest_api.application.id
  resource_id        = aws_api_gateway_rest_api.application.root_resource_id
  http_method        = aws_api_gateway_method.send.http_method
  status_code        = aws_api_gateway_method_response.accepted.status_code
  response_templates = { "application/json" = "{\"accepted\":true}" }
  depends_on         = [aws_api_gateway_integration.send]
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  triggers    = { redeployment = sha1(jsonencode([aws_api_gateway_integration.send.uri, aws_api_gateway_integration.send.request_templates, aws_api_gateway_integration.send.credentials, aws_api_gateway_integration_response.accepted.response_templates])) }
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
output "queues" { value = { for key, queue in aws_sqs_queue.messages : key => queue.url } }
output "endpoint" { value = "${var.endpoint}/_aws/apigateway-rest/${aws_api_gateway_rest_api.application.id}/${aws_api_gateway_stage.release.stage_name}/" }
