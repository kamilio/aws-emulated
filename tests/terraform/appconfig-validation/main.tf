terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "lambda_endpoint" { type = string }
variable "logs_endpoint" { type = string }
variable "port" {
  type    = number
  default = 8080
}
variable "minimum_port" {
  type    = number
  default = 1
}
variable "revision" { default = "one" }
variable "growth_factor" { default = 100 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    sts            = var.sts_endpoint
    appconfig      = var.endpoint
    lambda         = var.lambda_endpoint
    cloudwatchlogs = var.logs_endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_appconfig_application" "app" {
  name        = "local-application"
  description = "Configuration ${var.revision}"
  tags        = { Revision = var.revision }
}
resource "aws_appconfig_environment" "local" {
  application_id = aws_appconfig_application.app.id
  name           = "local"
  description    = "Environment ${var.revision}"
  tags           = { Revision = var.revision }
}
resource "aws_appconfig_configuration_profile" "settings" {
  application_id = aws_appconfig_application.app.id
  name           = "settings"
  location_uri   = "hosted"
  type           = "AWS.Freeform"
  validator {
    type = "JSON_SCHEMA"
    content = jsonencode({
      "$schema"            = "http://json-schema.org/draft-04/schema#"
      type                 = "object"
      required             = ["port"]
      additionalProperties = false
      properties           = { port = { type = "integer", minimum = 1, maximum = 65535 }, slow = { type = "boolean" } }
    })
  }
  validator {
    type    = "LAMBDA"
    content = aws_lambda_alias.validator.arn
  }
  description = "Profile ${var.revision}"
  tags        = { Revision = var.revision }
}
resource "aws_appconfig_hosted_configuration_version" "settings" {
  application_id           = aws_appconfig_application.app.id
  configuration_profile_id = aws_appconfig_configuration_profile.settings.configuration_profile_id
  content_type             = "application/json"
  content                  = jsonencode({ port = var.port })
  description              = "Version ${var.revision}"
}
resource "aws_appconfig_deployment_strategy" "local" {
  name                           = "local-immediate"
  description                    = "Strategy ${var.revision}"
  deployment_duration_in_minutes = 0
  final_bake_time_in_minutes     = 0
  growth_factor                  = var.growth_factor
  growth_type                    = "LINEAR"
  replicate_to                   = "NONE"
  tags                           = { Revision = var.revision }
}
resource "aws_appconfig_deployment" "settings" {
  application_id           = aws_appconfig_application.app.id
  environment_id           = aws_appconfig_environment.local.environment_id
  configuration_profile_id = aws_appconfig_configuration_profile.settings.configuration_profile_id
  configuration_version    = aws_appconfig_hosted_configuration_version.settings.version_number
  deployment_strategy_id   = aws_appconfig_deployment_strategy.local.id
  description              = "Deployment ${var.revision}"
  tags                     = { Revision = var.revision }
}
output "application" { value = aws_appconfig_application.app.id }
output "environment" { value = aws_appconfig_environment.local.environment_id }
output "profile" { value = aws_appconfig_configuration_profile.settings.configuration_profile_id }
output "version" { value = aws_appconfig_hosted_configuration_version.settings.version_number }
output "strategy" { value = aws_appconfig_deployment_strategy.local.id }
output "deployment" { value = aws_appconfig_deployment.settings.deployment_number }

resource "aws_cloudwatch_log_group" "validator" {
  name              = "/aws/lambda/appconfig-validator"
  retention_in_days = 7
}
resource "aws_lambda_function" "validator" {
  function_name    = "appconfig-validator"
  role             = "arn:aws:iam::000000000000:role/appconfig-validator"
  runtime          = "nodejs22.x"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  timeout          = 20
  publish          = true
  environment { variables = { MINIMUM_PORT = tostring(var.minimum_port) } }
  depends_on = [aws_cloudwatch_log_group.validator]
}
resource "aws_lambda_alias" "validator" {
  name             = "live"
  function_name    = aws_lambda_function.validator.function_name
  function_version = aws_lambda_function.validator.version
}
resource "aws_lambda_permission" "appconfig" {
  statement_id  = "AllowAppConfig"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.validator.function_name
  qualifier     = aws_lambda_alias.validator.name
  principal     = "appconfig.amazonaws.com"
}
output "validator" { value = aws_lambda_alias.validator.arn }
