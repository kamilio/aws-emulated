terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "capture" { default = false }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    rds = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_db_instance" "database" {
  identifier              = "snapshot-source"
  engine                  = "postgres"
  engine_version          = "16"
  instance_class          = "db.t3.micro"
  allocated_storage       = 20
  db_name                 = "app"
  username                = "developer"
  password                = "terraform-local-password"
  backup_retention_period = 0
  skip_final_snapshot     = true
  apply_immediately       = true
}
resource "aws_db_snapshot" "database" {
  count                  = var.capture ? 1 : 0
  db_instance_identifier = aws_db_instance.database.identifier
  db_snapshot_identifier = "terraform-backup"
  tags                   = { Environment = var.environment }
}
data "aws_db_snapshot" "latest" {
  count                  = var.capture ? 1 : 0
  db_instance_identifier = aws_db_instance.database.identifier
  snapshot_type          = "manual"
  most_recent            = true
  depends_on             = [aws_db_snapshot.database]
}
output "snapshot_arn" { value = try(data.aws_db_snapshot.latest[0].db_snapshot_arn, null) }
