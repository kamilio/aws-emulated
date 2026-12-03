terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "layer_source" {
  type    = object({ bucket = string, key = string, version = string })
  default = null
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    lambda = lookup(var.service_endpoints, "lambda", var.endpoint)
    sts    = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_lambda_layer_version" "dependencies" {
  layer_name               = "terraform-dependencies"
  filename                 = var.layer_source == null ? "layer.zip" : null
  s3_bucket                = try(var.layer_source.bucket, null)
  s3_key                   = try(var.layer_source.key, null)
  s3_object_version        = try(var.layer_source.version, null)
  source_code_hash         = filebase64sha256("layer.zip")
  compatible_runtimes      = ["python3.11"]
  compatible_architectures = ["x86_64"]
  description              = "Local application dependencies"
  license_info             = "MIT"
}
resource "aws_lambda_layer_version_permission" "consumer" {
  layer_name     = aws_lambda_layer_version.dependencies.layer_name
  version_number = aws_lambda_layer_version.dependencies.version
  statement_id   = "AllowConsumer"
  action         = "lambda:GetLayerVersion"
  principal      = "111111111111"
}
data "aws_lambda_layer_version" "latest" {
  layer_name         = aws_lambda_layer_version.dependencies.layer_name
  compatible_runtime = "python3.11"
}
resource "aws_lambda_function" "app" {
  function_name    = "terraform-layer-function"
  role             = "arn:aws:iam::000000000000:role/local"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  timeout          = 10
  memory_size      = 256
  layers           = [aws_lambda_layer_version.dependencies.arn]
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
output "layer" { value = aws_lambda_layer_version.dependencies.arn }
output "version" { value = aws_lambda_layer_version.dependencies.version }
output "function_version" { value = aws_lambda_function.app.version }
output "latest" { value = data.aws_lambda_layer_version.latest.arn }
