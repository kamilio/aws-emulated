terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "source_enabled" { default = true }
variable "restore_source_resource_id" {
  type    = string
  default = null
}
variable "retention" { default = 7 }
variable "revision" { default = "one" }
variable "password" {
  default   = "terraform-backup-password"
  sensitive = true
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { rds = var.endpoint }
}
resource "aws_rds_cluster" "source" {
  count                    = var.source_enabled ? 1 : 0
  cluster_identifier       = "backup-source"
  engine                   = "aurora-postgresql"
  engine_version           = "16"
  database_name            = "app"
  master_username          = "developer"
  master_password          = var.password
  backup_retention_period  = var.retention
  delete_automated_backups = false
  skip_final_snapshot      = true
  apply_immediately        = true
  storage_encrypted        = false
  tags                     = { Revision = var.revision }
}
resource "aws_rds_cluster" "restored" {
  count                   = var.restore_source_resource_id == null ? 0 : 1
  cluster_identifier      = "backup-restored"
  engine                  = "aurora-postgresql"
  engine_version          = "16"
  backup_retention_period = var.retention
  skip_final_snapshot     = true
  apply_immediately       = true
  storage_encrypted       = false
  tags                    = { Revision = var.revision }
  restore_to_point_in_time {
    source_cluster_resource_id = var.restore_source_resource_id
    use_latest_restorable_time = true
    restore_type               = "full-copy"
  }
}
