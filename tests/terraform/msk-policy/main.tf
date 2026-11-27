terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "cluster_arn" { type = string }
variable "sid" { default = "Development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { kafka = var.endpoint }
}
resource "aws_msk_cluster_policy" "app" {
  cluster_arn = var.cluster_arn
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = var.sid
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::000000000000:root" }
      Action    = ["kafka:DescribeClusterV2", "kafka:GetBootstrapBrokers"]
      Resource  = var.cluster_arn
    }]
  })
}
output "version" { value = aws_msk_cluster_policy.app.current_version }
output "policy" { value = jsondecode(aws_msk_cluster_policy.app.policy) }
