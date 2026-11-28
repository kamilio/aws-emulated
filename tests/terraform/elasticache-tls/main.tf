terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "nodes" { default = 2 }
variable "auth_token" {
  type      = string
  sensitive = true
}
variable "auth_strategy" { default = "ROTATE" }
variable "tls_mode" { default = "required" }
variable "user_group_ids" {
  type    = list(string)
  default = null
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { elasticache = var.endpoint }
}
resource "aws_elasticache_parameter_group" "cache" {
  name   = "terraform-tls"
  family = "redis7"
  parameter {
    name  = "timeout"
    value = "45"
  }
}
resource "aws_elasticache_replication_group" "cache" {
  replication_group_id       = "terraform-tls"
  description                = "Authenticated encrypted Redis"
  engine                     = "redis"
  engine_version             = "7.0"
  node_type                  = "cache.t3.micro"
  num_cache_clusters         = var.nodes
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = false
  transit_encryption_enabled = true
  transit_encryption_mode    = var.tls_mode
  auth_token                 = var.auth_token
  auth_token_update_strategy = var.auth_strategy
  user_group_ids             = var.user_group_ids
  parameter_group_name       = aws_elasticache_parameter_group.cache.name
  apply_immediately          = true
  snapshot_retention_limit   = 0
  tags                       = { Environment = "development" }
}
output "id" { value = aws_elasticache_replication_group.cache.id }
output "primary" { value = aws_elasticache_replication_group.cache.primary_endpoint_address }
output "reader" { value = aws_elasticache_replication_group.cache.reader_endpoint_address }
output "members" { value = aws_elasticache_replication_group.cache.member_clusters }
