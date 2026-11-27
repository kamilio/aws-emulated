terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "endpoint" { type = string }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ssm = var.endpoint }
}
data "aws_ssm_parameter" "latest" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}
data "aws_ssm_parameter" "version" {
  name = "${data.aws_ssm_parameter.latest.arn}:1"
}
data "aws_ssm_parameters_by_path" "images" {
  path            = "/aws/service/ami-amazon-linux-latest/"
  with_decryption = true
}
output "current" {
  value     = data.aws_ssm_parameter.latest.value
  sensitive = true
}
output "version" {
  value     = data.aws_ssm_parameter.version.value
  sensitive = true
}
output "catalog" {
  value     = zipmap(data.aws_ssm_parameters_by_path.images.names, data.aws_ssm_parameters_by_path.images.values)
  sensitive = true
}
