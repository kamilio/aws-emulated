terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "restoring" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { rds = var.endpoint }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_db_cluster_snapshot" "backup" {
  db_cluster_identifier          = "application"
  db_cluster_snapshot_identifier = "terraform-backup"
  tags                           = { Environment = var.environment }
}
resource "aws_rds_cluster" "restored" {
  cluster_identifier      = "terraform-restored"
  snapshot_identifier     = var.restoring ? aws_db_cluster_snapshot.backup.db_cluster_snapshot_arn : null
  engine                  = "aurora-postgresql"
  engine_version          = "16"
  master_password         = "restored-terraform-password"
  backup_retention_period = 1
  skip_final_snapshot     = true
  storage_encrypted       = false
  apply_immediately       = true
  tags                    = { Environment = var.environment }
}
