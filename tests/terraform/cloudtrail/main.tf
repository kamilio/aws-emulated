terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "revision" { default = "one" }
variable "logging" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3             = var.endpoints["s3"]
    iam            = var.endpoints["iam"]
    cloudtrail     = var.endpoints["cloudtrail"]
    cloudwatchlogs = var.endpoints["logs"]
  }
}
resource "aws_s3_bucket" "audit" {
  bucket        = "terraform-cloudtrail-audit"
  force_destroy = true
}
resource "aws_s3_bucket" "app" {
  bucket        = "terraform-cloudtrail-app"
  force_destroy = true
}
resource "aws_iam_user" "app" {
  name = "terraform-cloudtrail-user"
  tags = { Revision = var.revision }
}
resource "aws_cloudwatch_log_group" "audit" {
  name              = "/aws/cloudtrail/terraform"
  retention_in_days = 7
  tags              = { Revision = var.revision }
}
resource "aws_iam_role" "audit" {
  name = "terraform-cloudtrail-logs"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "cloudtrail.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy" "audit" {
  name = "logs"
  role = aws_iam_role.audit.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.audit.arn}:*" }]
  })
}
resource "aws_cloudtrail" "app" {
  name                          = "terraform-cloudtrail"
  s3_bucket_name                = aws_s3_bucket.audit.id
  s3_key_prefix                 = var.revision
  enable_logging                = var.logging
  cloud_watch_logs_group_arn    = "${aws_cloudwatch_log_group.audit.arn}:*"
  cloud_watch_logs_role_arn     = aws_iam_role.audit.arn
  include_global_service_events = true
  is_multi_region_trail         = true
  tags                          = { Revision = var.revision }
  event_selector {
    read_write_type           = "WriteOnly"
    include_management_events = false
    data_resource {
      type   = "AWS::S3::Object"
      values = ["${aws_s3_bucket.app.arn}/selected/"]
    }
  }
}
output "trail_arn" { value = aws_cloudtrail.app.arn }
