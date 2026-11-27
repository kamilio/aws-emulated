terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "endpoint" { type = string }
variable "listener_port" { type = number }
variable "environment" { default = "development" }
variable "multi_value" { default = false }
variable "health_enabled" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2    = var.endpoint
    elbv2  = var.endpoint
    lambda = var.endpoint
    iam    = var.endpoint
    sts    = var.endpoint
  }
}
resource "aws_vpc" "app" { cidr_block = "10.82.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.82.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_iam_role" "function" {
  name               = "alb-lambda-function"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "lambda.amazonaws.com" }, Action = "sts:AssumeRole" }] })
}
resource "aws_lambda_function" "handler" {
  function_name    = "alb-lambda-handler"
  role             = aws_iam_role.function.arn
  runtime          = "python3.11"
  handler          = "app.handler"
  filename         = "function.zip"
  source_code_hash = filebase64sha256("function.zip")
  memory_size      = 256
  timeout          = 5
  publish          = true
  environment { variables = { ENVIRONMENT = var.environment } }
}
resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.handler.function_name
  function_version = aws_lambda_function.handler.version
}
resource "aws_lb" "app" {
  name               = "terraform-lambda-alb"
  internal           = true
  load_balancer_type = "application"
  subnets            = aws_subnet.app[*].id
  tags               = { Environment = var.environment }
}
resource "aws_lb_target_group" "app" {
  name                               = "terraform-lambda-target"
  target_type                        = "lambda"
  lambda_multi_value_headers_enabled = var.multi_value
  health_check {
    enabled             = var.health_enabled
    path                = "/health"
    interval            = 5
    timeout             = 2
    healthy_threshold   = 2
    unhealthy_threshold = 2
    matcher             = "200"
  }
  tags = { Environment = var.environment }
}
resource "aws_lambda_permission" "alb" {
  statement_id  = "AllowALB"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.handler.function_name
  qualifier     = aws_lambda_alias.live.name
  principal     = "elasticloadbalancing.amazonaws.com"
  source_arn    = aws_lb_target_group.app.arn
}
resource "aws_lb_target_group_attachment" "app" {
  target_group_arn = aws_lb_target_group.app.arn
  target_id        = aws_lambda_alias.live.arn
  depends_on       = [aws_lambda_permission.alb]
}
resource "aws_lb_listener" "app" {
  load_balancer_arn = aws_lb.app.arn
  port              = var.listener_port
  protocol          = "HTTP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}
output "endpoint" { value = "http://${aws_lb.app.dns_name}:${var.listener_port}" }
output "balancer" { value = aws_lb.app.arn }
output "group" { value = aws_lb_target_group.app.arn }
output "listener" { value = aws_lb_listener.app.arn }
output "alias" { value = aws_lambda_alias.live.arn }
output "version" { value = aws_lambda_function.handler.version }
