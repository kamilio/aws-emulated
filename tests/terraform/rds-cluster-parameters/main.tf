terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "revision" { default = "one" }
variable "max_connections" { default = "45" }
variable "work_mem" { default = "8192" }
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
resource "aws_rds_cluster_parameter_group" "database" {
  name        = "native-parameters"
  family      = "aurora-postgresql16"
  description = "Native PostgreSQL cluster settings"
  parameter {
    name         = "max_connections"
    value        = var.max_connections
    apply_method = "pending-reboot"
  }
  dynamic "parameter" {
    for_each = var.work_mem == "remove" ? [] : [var.work_mem]
    content {
      name         = "work_mem"
      value        = parameter.value
      apply_method = "immediate"
    }
  }
  tags = { Revision = var.revision }
}
resource "aws_rds_cluster" "database" {
  cluster_identifier              = "native-cluster"
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.database.name
  engine                          = "aurora-postgresql"
  engine_version                  = "16"
  database_name                   = "app"
  master_username                 = "developer"
  master_password                 = "terraform-cluster-password"
  backup_retention_period         = 0
  skip_final_snapshot             = true
  apply_immediately               = true
  storage_encrypted               = false
}
resource "aws_rds_cluster_instance" "writer" {
  identifier                 = "native-writer"
  cluster_identifier         = aws_rds_cluster.database.id
  instance_class             = "db.t3.medium"
  engine                     = aws_rds_cluster.database.engine
  engine_version             = aws_rds_cluster.database.engine_version
  publicly_accessible        = false
  auto_minor_version_upgrade = true
  apply_immediately          = true
}
