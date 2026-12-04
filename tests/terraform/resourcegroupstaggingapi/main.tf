terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "service_endpoints" { type = map(string) }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "111122223333"
  secret_key                  = "local"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  s3_use_path_style           = true
  endpoints {
    s3                       = var.service_endpoints.s3
    sqs                      = var.service_endpoints.sqs
    cloudwatchlogs           = var.service_endpoints.logs
    resourcegroupstaggingapi = var.service_endpoints.resourcegroupstaggingapi
  }
  default_tags { tags = { Environment = var.environment, Project = "tagging-fixture" } }
}
resource "aws_s3_bucket" "app" {
  bucket        = "tagging-terraform-bucket"
  force_destroy = true
}
resource "aws_sqs_queue" "jobs" { name = "tagging-terraform-jobs" }
resource "aws_cloudwatch_log_group" "app" { name = "/tagging-terraform" }
data "aws_resourcegroupstaggingapi_resources" "app" {
  resource_type_filters = ["s3:bucket", "sqs:queue", "logs:log-group"]
  tag_filter {
    key    = "Environment"
    values = [var.environment]
  }
  tag_filter {
    key    = "Project"
    values = ["tagging-fixture"]
  }
  depends_on = [aws_s3_bucket.app, aws_sqs_queue.jobs, aws_cloudwatch_log_group.app]
}
output "discovered" { value = sort(data.aws_resourcegroupstaggingapi_resources.app.resource_tag_mapping_list[*].resource_arn) }
output "expected" { value = sort([aws_s3_bucket.app.arn, aws_sqs_queue.jobs.arn, aws_cloudwatch_log_group.app.arn]) }
output "queue_url" { value = aws_sqs_queue.jobs.url }
