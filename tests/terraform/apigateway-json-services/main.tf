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
    apigateway = lookup(var.service_endpoints, "apigateway", var.endpoint)
    dynamodb   = lookup(var.service_endpoints, "dynamodb", var.endpoint)
    sfn        = lookup(var.service_endpoints, "states", var.endpoint)
    iam        = lookup(var.service_endpoints, "iam", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_partition" "current" {}
resource "aws_dynamodb_table" "items" {
  name         = "gateway-items"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "id"
  attribute {
    name = "id"
    type = "S"
  }
  tags = { Environment = var.environment }
}
resource "aws_iam_role" "execution" {
  name               = "local-api-workflow"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = ["apigateway.amazonaws.com", "states.amazonaws.com"] }, Action = "sts:AssumeRole" }] })
}
resource "aws_iam_role_policy" "execution" {
  name   = "write-and-execute"
  role   = aws_iam_role.execution.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = ["dynamodb:PutItem", "states:StartExecution"], Resource = [aws_dynamodb_table.items.arn, "arn:${data.aws_partition.current.partition}:states:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:stateMachine:local-gateway-flow*"] }] })
}
resource "aws_sfn_state_machine" "workflow" {
  name     = "local-gateway-flow"
  role_arn = aws_iam_role.execution.arn
  publish  = true
  definition = jsonencode({
    StartAt = "Wait"
    States = {
      Wait = { Type = "Wait", Seconds = 1, Next = "Write" }
      Write = {
        Type       = "Task", Resource = "arn:aws:states:::dynamodb:putItem", End = true
        Parameters = { TableName = aws_dynamodb_table.items.name, Item = { id = { "S.$" = "$.id" }, value = { "S.$" = "$.value" }, environment = { S = var.environment } } }
      }
    }
  })
  depends_on = [aws_iam_role_policy.execution]
}
resource "aws_sfn_alias" "live" {
  name = "live"
  routing_configuration {
    state_machine_version_arn = aws_sfn_state_machine.workflow.state_machine_version_arn
    weight                    = 100
  }
}
locals {
  integrations = {
    items = {
      service  = "dynamodb", action = "PutItem"
      template = <<-VTL
      {"TableName":"${aws_dynamodb_table.items.name}","Item":{"id":{"S":$input.json("$.id")},"value":{"S":$input.json("$.value")},"environment":{"S":"${var.environment}"}}}
      VTL
    }
    workflows = {
      service  = "states", action = "StartExecution"
      template = <<-VTL
      {"stateMachineArn":"${aws_sfn_alias.live.arn}","name":$input.json("$.id"),"input":"$util.escapeJavaScript($input.body).replaceAll("\\'","'")"}
      VTL
    }
  }
}
resource "aws_api_gateway_rest_api" "application" { name = "local-json-service-api" }
resource "aws_api_gateway_resource" "service" {
  for_each    = local.integrations
  rest_api_id = aws_api_gateway_rest_api.application.id
  parent_id   = aws_api_gateway_rest_api.application.root_resource_id
  path_part   = each.key
}
resource "aws_api_gateway_method" "service" {
  for_each      = local.integrations
  rest_api_id   = aws_api_gateway_rest_api.application.id
  resource_id   = aws_api_gateway_resource.service[each.key].id
  http_method   = "POST"
  authorization = "NONE"
}
resource "aws_api_gateway_integration" "service" {
  for_each                = local.integrations
  rest_api_id             = aws_api_gateway_rest_api.application.id
  resource_id             = aws_api_gateway_resource.service[each.key].id
  http_method             = aws_api_gateway_method.service[each.key].http_method
  integration_http_method = "POST"
  type                    = "AWS"
  credentials             = aws_iam_role.execution.arn
  uri                     = "arn:${data.aws_partition.current.partition}:apigateway:${data.aws_region.current.name}:${each.value.service}:action/${each.value.action}"
  passthrough_behavior    = "NEVER"
  request_templates       = { "application/json" = each.value.template }
  depends_on              = [aws_iam_role_policy.execution]
}
resource "aws_api_gateway_method_response" "success" {
  for_each    = local.integrations
  rest_api_id = aws_api_gateway_rest_api.application.id
  resource_id = aws_api_gateway_resource.service[each.key].id
  http_method = aws_api_gateway_method.service[each.key].http_method
  status_code = "200"
}
resource "aws_api_gateway_integration_response" "success" {
  for_each           = local.integrations
  rest_api_id        = aws_api_gateway_rest_api.application.id
  resource_id        = aws_api_gateway_resource.service[each.key].id
  http_method        = aws_api_gateway_method.service[each.key].http_method
  status_code        = aws_api_gateway_method_response.success[each.key].status_code
  response_templates = { "application/json" = "" }
  depends_on         = [aws_api_gateway_integration.service]
}
resource "aws_api_gateway_deployment" "release" {
  rest_api_id = aws_api_gateway_rest_api.application.id
  triggers    = { redeployment = sha1(jsonencode([for key in keys(local.integrations) : [aws_api_gateway_integration.service[key].uri, aws_api_gateway_integration.service[key].request_templates, aws_api_gateway_integration_response.success[key].response_templates]])) }
  lifecycle { create_before_destroy = true }
}
resource "aws_api_gateway_stage" "release" {
  rest_api_id   = aws_api_gateway_rest_api.application.id
  deployment_id = aws_api_gateway_deployment.release.id
  stage_name    = "release"
}
output "api" { value = aws_api_gateway_rest_api.application.id }
output "resources" { value = { for key, resource in aws_api_gateway_resource.service : key => resource.id } }
output "deployment" { value = aws_api_gateway_deployment.release.id }
output "table" { value = aws_dynamodb_table.items.name }
output "alias" { value = aws_sfn_alias.live.arn }
output "endpoint" { value = "${var.endpoint}/_aws/apigateway-rest/${aws_api_gateway_rest_api.application.id}/${aws_api_gateway_stage.release.stage_name}" }
