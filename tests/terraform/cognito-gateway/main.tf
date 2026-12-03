terraform {
  required_version = ">= 1.15.8"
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
variable "scope" { default = "aws.cognito.signin.user.admin" }
module "identity" {
  source            = "../cognito"
  endpoint          = var.endpoint
  service_endpoints = var.service_endpoints
}
module "gateway" {
  source            = "../apigatewayv2-jwt"
  endpoint          = var.endpoint
  service_endpoints = var.service_endpoints
  backend           = var.backend
  issuer            = "https://${module.identity.endpoint}"
  audience          = module.identity.client
  scopes            = [var.scope]
}
output "identity" {
  value = {
    pool   = module.identity.pool
    client = module.identity.client
    secret = module.identity.client_secret
    issuer = "https://${module.identity.endpoint}"
  }
  sensitive = true
}
output "api" { value = module.gateway.api }
output "authorizer" { value = module.gateway.authorizer }
output "endpoint" { value = module.gateway.endpoint }
