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
variable "allowed" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam    = lookup(var.service_endpoints, "iam", var.endpoint)
    lambda = lookup(var.service_endpoints, "lambda", var.endpoint)
    sts    = lookup(var.service_endpoints, "sts", var.endpoint)
  }
}
resource "aws_lambda_function" "app" {
  function_name    = "rust-terraform-private-url"
  role             = "arn:aws:iam::000000000000:role/lambda-role"
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  publish          = true
  timeout          = 10
  memory_size      = 256
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.app.function_name
  function_version = aws_lambda_function.app.version
}
resource "aws_lambda_function_url" "app" {
  function_name      = aws_lambda_function.app.function_name
  qualifier          = aws_lambda_alias.live.name
  authorization_type = "AWS_IAM"
}
resource "aws_iam_user" "caller" {
  name = "rust-terraform-url-caller"
}
resource "aws_iam_access_key" "caller" {
  user = aws_iam_user.caller.name
}
resource "aws_iam_user_policy" "caller" {
  name = "InvokeUrl"
  user = aws_iam_user.caller.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = var.allowed ? "Allow" : "Deny"
      Action   = ["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"]
      Resource = aws_lambda_alias.live.arn
      Condition = {
        StringEquals = { "lambda:FunctionUrlAuthType" = "AWS_IAM" }
        Bool         = { "lambda:InvokedViaFunctionUrl" = "true" }
      }
    }]
  })
}
output "function_url" { value = aws_lambda_function_url.app.function_url }
output "caller_arn" { value = aws_iam_user.caller.arn }
output "access_key" { value = aws_iam_access_key.caller.id }
output "secret_key" {
  value     = aws_iam_access_key.caller.secret
  sensitive = true
}
