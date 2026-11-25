terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { acm = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_acm_certificate" "app" {
  private_key       = file("${path.module}/key.pem")
  certificate_body  = file("${path.module}/cert.pem")
  certificate_chain = file("${path.module}/chain.pem")
  tags = { Revision = var.revision }
}
data "aws_acm_certificate" "selected" {
  domain      = "app.local"
  statuses    = ["ISSUED"]
  types       = ["IMPORTED"]
  most_recent = true
  depends_on  = [aws_acm_certificate.app]
}
output "arn" { value = aws_acm_certificate.app.arn }
output "selected" { value = data.aws_acm_certificate.selected.arn }
