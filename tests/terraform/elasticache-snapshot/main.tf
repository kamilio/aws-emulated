terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "snapshot_name" { type = string }
variable "nodes" { default = 2 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { elasticache = var.endpoint }
}
resource "aws_elasticache_replication_group" "cache" {
  replication_group_id       = "restored"
  description                = "Restore native Redis data"
  engine                     = "redis"
  engine_version             = "7.0"
  node_type                  = "cache.t3.micro"
  num_cache_clusters         = var.nodes
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = false
  transit_encryption_enabled = true
  snapshot_name              = var.snapshot_name
  snapshot_retention_limit   = 0
  apply_immediately          = true
  tags                       = { Environment = "development" }
}
