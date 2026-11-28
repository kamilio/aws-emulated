terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "replicated" { type = bool }
variable "apply_immediately" { default = true }
variable "snapshot_retention_limit" { default = 0 }
variable "snapshot_window" {
  type    = string
  default = null
}
variable "snapshot_name" {
  type    = string
  default = null
}
variable "final_snapshot_identifier" {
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
resource "aws_elasticache_cluster" "cache" {
  count                     = var.replicated ? 0 : 1
  cluster_id                = "cache"
  engine                    = "redis"
  engine_version            = "7.0"
  node_type                 = "cache.t3.micro"
  num_cache_nodes           = 1
  snapshot_name             = var.snapshot_name
  final_snapshot_identifier = var.final_snapshot_identifier
  snapshot_retention_limit  = var.snapshot_retention_limit
  snapshot_window           = var.snapshot_window
  apply_immediately         = var.apply_immediately
}
resource "aws_elasticache_replication_group" "cache" {
  count                      = var.replicated ? 1 : 0
  replication_group_id       = "replicated"
  description                = "Redis final snapshot lifecycle"
  engine                     = "redis"
  engine_version             = "7.0"
  node_type                  = "cache.t3.micro"
  num_cache_clusters         = 2
  automatic_failover_enabled = true
  at_rest_encryption_enabled = false
  snapshot_name              = var.snapshot_name
  final_snapshot_identifier  = var.final_snapshot_identifier
  snapshot_retention_limit   = var.snapshot_retention_limit
  snapshot_window            = var.snapshot_window
  apply_immediately          = var.apply_immediately
}
