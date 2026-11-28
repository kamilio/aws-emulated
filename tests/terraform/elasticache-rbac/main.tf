terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "nodes" { default = 2 }
variable "password" {
  type      = string
  sensitive = true
}
variable "access" { default = "on ~app:* &app:* +@all" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { elasticache = var.endpoint }
}
resource "aws_elasticache_user" "disabled" {
  user_id              = "disabled"
  user_name            = "default"
  engine               = "REDIS"
  access_string        = "off -@all"
  no_password_required = true
}
resource "aws_elasticache_user" "app" {
  user_id       = "app"
  user_name     = "app"
  engine        = "REDIS"
  access_string = var.access
  passwords     = [var.password]
  tags          = { Environment = "development" }
}
resource "aws_elasticache_user_group" "app" {
  user_group_id = "applications"
  engine        = "REDIS"
  user_ids      = [aws_elasticache_user.disabled.user_id]
  tags          = { Environment = "development" }
  lifecycle { ignore_changes = [user_ids] }
}
resource "aws_elasticache_user_group_association" "app" {
  user_group_id = aws_elasticache_user_group.app.user_group_id
  user_id       = aws_elasticache_user.app.user_id
}
resource "aws_elasticache_replication_group" "cache" {
  replication_group_id       = "replicated"
  description                = "Native Redis permissions"
  engine                     = "redis"
  engine_version             = "7.0"
  node_type                  = "cache.t3.micro"
  num_cache_clusters         = var.nodes
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = false
  transit_encryption_enabled = true
  transit_encryption_mode    = "required"
  user_group_ids             = [aws_elasticache_user_group.app.user_group_id]
  apply_immediately          = true
  snapshot_retention_limit   = 0
  depends_on                 = [aws_elasticache_user_group_association.app]
}
