terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "revision" { default = "one" }
variable "attachments" { default = true }
locals {
  endpoints = jsondecode(file(var.discovery_file)).services
  provider  = "cognito-idp.us-east-1.amazonaws.com/us-east-1_example"
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cognitoidentity = local.endpoints["cognito-identity"]
    sts             = local.endpoints.sts
  }
  default_tags { tags = { Project = "local-identity" } }
}
resource "aws_cognito_identity_pool" "app" {
  identity_pool_name               = "local identity"
  allow_unauthenticated_identities = var.revision == "two"
  allow_classic_flow               = true
  developer_provider_name          = "login.local.test"
  supported_login_providers        = { "graph.facebook.com" = "123456789" }
  openid_connect_provider_arns     = ["arn:aws:iam::000000000000:oidc-provider/login.local.test"]
  saml_provider_arns               = ["arn:aws:iam::000000000000:saml-provider/local"]
  cognito_identity_providers {
    client_id               = "local_client"
    provider_name           = local.provider
    server_side_token_check = true
  }
  tags = { Environment = var.revision }
}
resource "aws_cognito_identity_pool_roles_attachment" "app" {
  count            = var.attachments ? 1 : 0
  identity_pool_id = aws_cognito_identity_pool.app.id
  roles = {
    authenticated   = "arn:aws:iam::000000000000:role/authenticated-${var.revision}"
    unauthenticated = "arn:aws:iam::000000000000:role/guest"
  }
  role_mapping {
    identity_provider         = "${local.provider}:local_client"
    ambiguous_role_resolution = "Deny"
    type                      = "Rules"
    mapping_rule {
      claim      = "custom:team"
      match_type = "Equals"
      value      = "engineering"
      role_arn   = "arn:aws:iam::000000000000:role/engineering"
    }
  }
}
resource "aws_cognito_identity_pool_provider_principal_tag" "app" {
  count                  = var.attachments ? 1 : 0
  identity_pool_id       = aws_cognito_identity_pool.app.id
  identity_provider_name = local.provider
  use_defaults           = false
  principal_tags         = { team = "custom:${var.revision}" }
}
output "pool" {
  value = {
    id       = aws_cognito_identity_pool.app.id
    arn      = aws_cognito_identity_pool.app.arn
    provider = local.provider
  }
}
