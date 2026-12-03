terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "revision" { default = "one" }
variable "growth_factor" { default = 100 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    appconfig = var.endpoint
    sts       = var.sts_endpoint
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
  description    = "Profile ${var.revision}"
  tags           = { Revision = var.revision }
}
resource "aws_appconfig_hosted_configuration_version" "settings" {
  application_id           = aws_appconfig_application.app.id
  configuration_profile_id = aws_appconfig_configuration_profile.settings.configuration_profile_id
  content_type             = "application/json"
  content                  = jsonencode({ revision = var.revision, enabled = true })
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
