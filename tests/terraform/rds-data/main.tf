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
  default   = "terraform-data-api-password"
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
resource "aws_db_instance" "database" {
  identifier              = "data-api"
  engine                  = "postgres"
  engine_version          = "16"
  instance_class          = "db.t3.micro"
  allocated_storage       = 20
  db_name                 = "app"
  username                = "developer"
  password                = var.password
  backup_retention_period = 0
  skip_final_snapshot     = true
  apply_immediately       = true
  tags                    = { Revision = var.revision }
}
resource "aws_secretsmanager_secret" "database" {
  name                    = "data-api"
  recovery_window_in_days = 0
  tags                    = { Revision = var.revision }
}
resource "aws_secretsmanager_secret_version" "database" {
  secret_id     = aws_secretsmanager_secret.database.id
  secret_string = jsonencode({ username = aws_db_instance.database.username, password = var.password })
}
output "database_arn" { value = aws_db_instance.database.arn }
output "secret_arn" { value = aws_secretsmanager_secret.database.arn }
output "secret_version" { value = aws_secretsmanager_secret_version.database.version_id }
