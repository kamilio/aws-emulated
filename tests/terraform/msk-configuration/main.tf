terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "name" { type = string }
variable "partitions" { default = 3 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { kafka = var.endpoint }
}
resource "aws_msk_configuration" "selected" {
  name              = "zz-${var.name}"
  kafka_versions    = ["3.9.x"]
  description       = "Configuration found through a paginated catalog"
  server_properties = "num.partitions=${var.partitions}\n"
}
data "aws_msk_configuration" "selected" {
  name       = aws_msk_configuration.selected.name
  depends_on = [aws_msk_configuration.selected]
}
output "configuration" {
  value = {
    arn               = data.aws_msk_configuration.selected.arn
    latest_revision   = data.aws_msk_configuration.selected.latest_revision
    server_properties = data.aws_msk_configuration.selected.server_properties
  }
}
