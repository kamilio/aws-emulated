terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "environment" { default = "development" }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    rds            = local.endpoints.rds
    elasticache    = local.endpoints.elasticache
    cloudwatchlogs = local.endpoints.logs
  }
}
resource "aws_db_parameter_group" "database" {
  name   = "standalone-postgres"
  family = "postgres16"
  parameter {
    name  = "log_statement"
    value = "all"
  }
}
resource "aws_db_instance" "database" {
  identifier              = "standalone-postgres"
  engine                  = "postgres"
  engine_version          = "16"
  instance_class          = "db.t3.micro"
  allocated_storage       = 20
  db_name                 = "app"
  username                = "developer"
  password                = "local-terraform-password"
  parameter_group_name    = aws_db_parameter_group.database.name
  backup_retention_period = 0
  skip_final_snapshot     = true
  apply_immediately       = true
  tags                    = { Environment = var.environment }
}
resource "aws_elasticache_cluster" "cache" {
  cluster_id                 = "standalone-cache"
  engine                     = "redis"
  engine_version             = "7.0"
  node_type                  = "cache.t3.micro"
  num_cache_nodes            = 1
  apply_immediately          = true
  auto_minor_version_upgrade = false
  snapshot_retention_limit   = 0
  tags                       = { Environment = var.environment }
}
