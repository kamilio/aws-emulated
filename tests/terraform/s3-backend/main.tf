terraform {
  required_version = ">= 1.15.8"
  backend "s3" {}
}

variable "message" {
  type    = string
  default = "Terraform state persisted in local S3"
}

resource "terraform_data" "app" {
  input = var.message
}

output "message" { value = terraform_data.app.output }
