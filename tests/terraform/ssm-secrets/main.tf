terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "endpoint" { type = string }
variable "password" {
  default   = "development-password"
  sensitive = true
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
    ssm            = lookup(var.service_endpoints, "ssm", var.endpoint)
  }
}
resource "aws_kms_key" "app" { deletion_window_in_days = 7 }
resource "aws_secretsmanager_secret" "app" {
  name                    = "local-ssm-reference"
  kms_key_id              = aws_kms_key.app.arn
  recovery_window_in_days = 0
}
resource "aws_secretsmanager_secret_version" "initial" {
  secret_id      = aws_secretsmanager_secret.app.id
  secret_string  = "original-password"
  version_stages = ["stable"]
}
resource "aws_secretsmanager_secret_version" "current" {
  secret_id      = aws_secretsmanager_secret.app.id
  secret_string  = var.password
  version_stages = ["AWSCURRENT"]
  depends_on     = [aws_secretsmanager_secret_version.initial]
}
data "aws_ssm_parameter" "current" {
  name            = "/aws/reference/secretsmanager/${aws_secretsmanager_secret.app.name}"
  with_decryption = true
  depends_on      = [aws_secretsmanager_secret_version.current]
}
data "aws_ssm_parameter" "stable" {
  name            = "/aws/reference/secretsmanager/${aws_secretsmanager_secret.app.name}:stable"
  with_decryption = true
  depends_on      = [aws_secretsmanager_secret_version.current]
}
data "aws_ssm_parameter" "pinned" {
  name            = "/aws/reference/secretsmanager/${aws_secretsmanager_secret.app.name}:${aws_secretsmanager_secret_version.initial.version_id}"
  with_decryption = true
  depends_on      = [aws_secretsmanager_secret_version.current]
}
output "secret" { value = aws_secretsmanager_secret.app.arn }
output "key" { value = aws_kms_key.app.arn }
output "current_version" { value = aws_secretsmanager_secret_version.current.version_id }
output "reference_arn" { value = data.aws_ssm_parameter.current.arn }
output "reference_version" { value = data.aws_ssm_parameter.current.version }
output "values" {
  value     = [data.aws_ssm_parameter.current.value, data.aws_ssm_parameter.stable.value, data.aws_ssm_parameter.pinned.value]
  sensitive = true
}
