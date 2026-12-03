terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "revision" { default = "one" }
variable "manage_password" { default = true }
variable "password" {
  default   = "caller-managed-terraform-password"
  sensitive = true
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    rds            = lookup(var.service_endpoints, "rds", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
  }
}
resource "aws_kms_key" "database" {
  description             = "Local Aurora credentials"
  deletion_window_in_days = 7
  tags                    = { Revision = var.revision }
}
resource "aws_rds_cluster" "database" {
  cluster_identifier            = "native-cluster"
  engine                        = "aurora-postgresql"
  engine_version                = "16"
  database_name                 = "app"
  master_username               = "developer"
  manage_master_user_password   = var.manage_password ? true : null
  master_user_secret_kms_key_id = var.manage_password ? aws_kms_key.database.arn : null
  master_password               = var.manage_password ? null : var.password
  backup_retention_period       = 0
  skip_final_snapshot           = true
  apply_immediately             = true
  storage_encrypted             = false
  tags                          = { Revision = var.revision }
}
resource "aws_rds_cluster_instance" "writer" {
  identifier         = "native-writer"
  cluster_identifier = aws_rds_cluster.database.id
  engine             = aws_rds_cluster.database.engine
  engine_version     = aws_rds_cluster.database.engine_version
  instance_class     = "db.t3.medium"
  apply_immediately  = true
  tags               = { Revision = var.revision }
}
# The resource's computed secret block can stay empty in the plan when enabling
# management on an existing cluster. Read the current block after the update.
data "aws_rds_cluster" "database" {
  cluster_identifier = aws_rds_cluster.database.id
  depends_on         = [aws_rds_cluster.database]
}
data "aws_secretsmanager_secret" "database" {
  count = var.manage_password ? 1 : 0
  arn   = data.aws_rds_cluster.database.master_user_secret[0].secret_arn
}
output "database_arn" { value = aws_rds_cluster.database.arn }
output "secret_arn" { value = try(data.aws_secretsmanager_secret.database[0].arn, null) }
