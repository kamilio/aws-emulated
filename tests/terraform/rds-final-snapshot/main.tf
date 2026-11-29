terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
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
  identifier                = "final-source"
  engine                    = "postgres"
  engine_version            = "16"
  instance_class            = "db.t3.micro"
  allocated_storage         = 20
  db_name                   = "app"
  username                  = "developer"
  password                  = "terraform-local-password"
  backup_retention_period   = 0
  skip_final_snapshot       = false
  final_snapshot_identifier = "terraform-final"
  apply_immediately         = true
  copy_tags_to_snapshot     = true
  tags                      = { Environment = var.environment }
}
