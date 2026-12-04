terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "logs_endpoint" { type = string }
variable "revision" { default = "one" }
variable "logging" { default = true }
provider "aws" {
  region                  = "us-east-1"
  access_key              = "test"
  secret_key              = "test"
  skip_metadata_api_check = true
  endpoints {
    amp  = var.endpoint
    sts  = var.sts_endpoint
    logs = var.logs_endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_cloudwatch_log_group" "prometheus" {
  for_each          = toset(["one", "two"])
  name              = "/aws/prometheus/${each.key}"
  retention_in_days = 7
}
resource "aws_prometheus_workspace" "application" {
  alias = "application-${var.revision}"
  tags  = { Revision = var.revision }
  dynamic "logging_configuration" {
    for_each = var.logging ? [1] : []
    content { log_group_arn = "${aws_cloudwatch_log_group.prometheus[var.revision].arn}:*" }
  }
}
resource "aws_prometheus_rule_group_namespace" "application" {
  name         = "application-rules"
  workspace_id = aws_prometheus_workspace.application.id
  tags         = { Revision = var.revision }
  data         = <<-YAML
    groups:
      - name: application
        rules:
          - record: requests:${var.revision}
            expr: sum(http_requests_total)
    YAML
}
data "aws_prometheus_workspaces" "application" {
  alias_prefix = "application-${var.revision}"
  depends_on   = [aws_prometheus_workspace.application]
}
output "workspace" { value = aws_prometheus_workspace.application.id }
output "namespace" { value = aws_prometheus_rule_group_namespace.application.arn }
output "matches" { value = data.aws_prometheus_workspaces.application.workspace_ids }
output "prometheus_endpoint" { value = aws_prometheus_workspace.application.prometheus_endpoint }
