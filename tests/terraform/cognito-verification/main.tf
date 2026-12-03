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
variable "links" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    cognitoidp = var.endpoint
    ses        = lookup(var.service_endpoints, "ses", var.endpoint)
    sts        = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_ses_domain_identity" "app" { domain = "identity.example.test" }
resource "aws_ses_configuration_set" "app" { name = "identity-mail" }
resource "aws_cognito_user_pool" "app" {
  name                     = "local-signup"
  auto_verified_attributes = ["email"]
  admin_create_user_config {
    allow_admin_create_user_only = false
    invite_message_template {
      email_subject = "Your local invitation"
      email_message = "Username: {username}. Temporary password: {####}."
    }
  }
  account_recovery_setting {
    recovery_mechanism {
      name     = "verified_email"
      priority = 1
    }
  }
  email_configuration {
    email_sending_account  = "DEVELOPER"
    source_arn             = aws_ses_domain_identity.app.arn
    from_email_address     = "Local Identity <identity@identity.example.test>"
    reply_to_email_address = "support@identity.example.test"
    configuration_set      = aws_ses_configuration_set.app.name
  }
  verification_message_template {
    default_email_option  = var.links ? "CONFIRM_WITH_LINK" : "CONFIRM_WITH_CODE"
    email_subject         = "Local signup code"
    email_message         = "Enter {####} to confirm your local account."
    email_subject_by_link = "Local signup link"
    email_message_by_link = "Please {##confirm your local account##}."
  }
  schema {
    name                = "email"
    attribute_data_type = "String"
    mutable             = true
    required            = true
    string_attribute_constraints {
      min_length = 1
      max_length = 2048
    }
  }
}
resource "aws_cognito_user_pool_client" "app" {
  name                          = "local-application"
  user_pool_id                  = aws_cognito_user_pool.app.id
  generate_secret               = true
  explicit_auth_flows           = ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
  prevent_user_existence_errors = "ENABLED"
  enable_token_revocation       = true
  read_attributes               = ["email", "email_verified"]
  write_attributes              = ["email"]
}
output "pool" { value = aws_cognito_user_pool.app.id }
output "client" { value = aws_cognito_user_pool_client.app.id }
output "client_secret" {
  value     = aws_cognito_user_pool_client.app.client_secret
  sensitive = true
}

resource "aws_cognito_user" "invited" {
  user_pool_id             = aws_cognito_user_pool.app.id
  username                 = "invited-developer"
  desired_delivery_mediums = ["EMAIL"]
  temporary_password       = "Temporary-Password-123!"
  attributes               = { email = "invited@example.test" }
}
