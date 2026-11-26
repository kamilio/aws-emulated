terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "revision" { default = "one" }
variable "sending_enabled" { default = true }
variable "attach_configuration" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ses   = var.endpoint
    sesv2 = var.endpoint
    sts   = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_ses_domain_identity" "app" { domain = "app.example.test" }
resource "aws_ses_domain_dkim" "app" { domain = aws_ses_domain_identity.app.domain }
resource "aws_ses_domain_mail_from" "app" {
  domain                 = aws_ses_domain_identity.app.domain
  mail_from_domain       = "bounce.${aws_ses_domain_identity.app.domain}"
  behavior_on_mx_failure = "RejectMessage"
}
resource "aws_ses_configuration_set" "app" {
  name                       = "app-mail"
  sending_enabled            = var.sending_enabled
  reputation_metrics_enabled = true
  delivery_options { tls_policy = "Require" }
  tracking_options { custom_redirect_domain = "clicks.app.example.test" }
}
resource "aws_ses_template" "welcome" {
  name    = "app-welcome"
  subject = "Welcome ${var.revision} {{name}}"
  text    = "Hello {{name}}"
  html    = "<p>Hello {{name}}</p>"
}
resource "aws_sesv2_email_identity" "sender" {
  email_identity         = "sender@${aws_ses_domain_identity.app.domain}"
  configuration_set_name = var.attach_configuration ? aws_ses_configuration_set.app.name : null
  tags                   = { Revision = var.revision }
}
output "sender" { value = aws_sesv2_email_identity.sender.email_identity }
output "template" { value = aws_ses_template.welcome.name }
