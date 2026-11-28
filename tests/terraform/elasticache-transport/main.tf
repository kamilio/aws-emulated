terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "nodes" { default = 2 }
variable "encrypted" { default = false }
variable "mode" {
  type    = string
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
  name   = "terraform-transport"
  family = "redis7"
  parameter {
    name  = "timeout"
    value = "0"
  }
}
resource "aws_elasticache_replication_group" "cache" {
  replication_group_id       = "terraform-transport"
  description                = "Live Redis TLS migration"
  engine                     = "redis"
  engine_version             = "7.0"
  node_type                  = "cache.t3.micro"
  num_cache_clusters         = var.nodes
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = false
  transit_encryption_enabled = var.encrypted
  transit_encryption_mode    = var.mode
  parameter_group_name       = aws_elasticache_parameter_group.cache.name
  apply_immediately          = true
  snapshot_retention_limit   = 0
  tags                       = { Environment = "development" }
}
output "id" { value = aws_elasticache_replication_group.cache.id }
output "primary" { value = aws_elasticache_replication_group.cache.primary_endpoint_address }
output "reader" { value = aws_elasticache_replication_group.cache.reader_endpoint_address }
output "members" { value = aws_elasticache_replication_group.cache.member_clusters }
