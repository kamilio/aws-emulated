terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { secretsmanager = var.endpoint }
}
data "aws_secretsmanager_random_password" "generated" {
  password_length            = 24
  exclude_characters         = "aZ0"
  require_each_included_type = true
}
output "password_length" { value = length(data.aws_secretsmanager_random_password.generated.random_password) }
output "has_required_types" {
  value = alltrue([for pattern in ["[a-z]", "[A-Z]", "[0-9]", "[^a-zA-Z0-9]"] : can(regex(pattern, data.aws_secretsmanager_random_password.generated.random_password))])
}
