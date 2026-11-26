terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws      = { source = "hashicorp/aws", version = "= 6.74.0" }
    external = { source = "hashicorp/external", version = "= 2.4.2" }
    local    = { source = "hashicorp/local", version = "= 2.9.1" }
    null     = { source = "hashicorp/null", version = "= 3.3.2" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    iam            = var.endpoint
    sts            = var.endpoint
    lambda         = var.endpoint
    cloudwatchlogs = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
module "function" {
  source                            = "terraform-aws-modules/lambda/aws"
  version                           = "8.13.3"
  function_name                     = "module-function"
  handler                           = "app.handler"
  runtime                           = "python3.11"
  source_path                       = "${path.module}/app"
  publish                           = true
  memory_size                       = 256
  timeout                           = 10
  cloudwatch_logs_retention_in_days = 7
  create_lambda_function_url        = true
  authorization_type                = "NONE"
  environment_variables             = { ENVIRONMENT = var.environment }
  tags                              = { Environment = var.environment }
}
output "function_arn" { value = module.function.lambda_function_arn }
output "version" { value = module.function.lambda_function_version }
output "url" { value = module.function.lambda_function_url }
