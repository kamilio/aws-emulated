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
variable "password" {
  default   = "terraform-cluster-password"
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
  }
}
resource "aws_rds_cluster" "database" {
  cluster_identifier      = "native-cluster"
  engine                  = "aurora-postgresql"
  engine_version          = "16"
  database_name           = "app"
  master_username         = "developer"
  master_password         = var.password
  backup_retention_period = 1
  skip_final_snapshot     = true
  apply_immediately       = true
  enable_http_endpoint    = true
  storage_encrypted       = false
  tags                    = { Revision = var.revision }
}
resource "aws_secretsmanager_secret" "database" {
  name                    = "native-cluster"
  recovery_window_in_days = 0
  tags                    = { Revision = var.revision }
}
resource "aws_secretsmanager_secret_version" "database" {
  secret_id     = aws_secretsmanager_secret.database.id
  secret_string = jsonencode({ username = aws_rds_cluster.database.master_username, password = var.password })
}
output "database_arn" { value = aws_rds_cluster.database.arn }
output "secret_arn" { value = aws_secretsmanager_secret.database.arn }
output "secret_version" { value = aws_secretsmanager_secret_version.database.version_id }

variable "instance_class" { default = "db.t3.medium" }
resource "aws_rds_cluster_instance" "member" {
  count                      = 2
  identifier                 = "native-cluster-${count.index}"
  cluster_identifier         = aws_rds_cluster.database.id
  instance_class             = var.instance_class
  engine                     = aws_rds_cluster.database.engine
  engine_version             = aws_rds_cluster.database.engine_version
  promotion_tier             = count.index
  publicly_accessible        = false
  auto_minor_version_upgrade = true
  apply_immediately          = true
  tags                       = { Revision = var.revision }
}
output "member_identifiers" { value = aws_rds_cluster_instance.member[*].id }
