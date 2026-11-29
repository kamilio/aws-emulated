terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "snapshot_identifier" {
  type    = string
  default = null
}
variable "environment" { default = "development" }
variable "instance_class" { default = "db.t3.micro" }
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
resource "aws_db_parameter_group" "database" {
  name   = "restored-settings"
  family = "postgres16"
  parameter {
    name         = "max_connections"
    value        = "80"
    apply_method = "pending-reboot"
  }
}
resource "aws_db_instance" "database" {
  identifier              = "terraform-restored"
  snapshot_identifier     = var.snapshot_identifier
  engine                  = "postgres"
  engine_version          = "16"
  instance_class          = var.instance_class
  allocated_storage       = 30
  db_name                 = "app"
  username                = "developer"
  password                = "restored-terraform-password"
  parameter_group_name    = aws_db_parameter_group.database.name
  backup_retention_period = 0
  skip_final_snapshot     = true
  apply_immediately       = true
  tags                    = { Environment = var.environment }
}
output "endpoint" { value = aws_db_instance.database.endpoint }
