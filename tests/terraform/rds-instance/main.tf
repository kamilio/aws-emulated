terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "environment" { default = "development" }
variable "max_connections" { default = "100" }
variable "log_statement" { default = "none" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam = lookup(var.service_endpoints, "iam", var.endpoint)
    ec2 = lookup(var.service_endpoints, "ec2", var.endpoint)
    rds = var.endpoint
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "database" {
  cidr_block = "10.95.0.0/16"
}
resource "aws_subnet" "database" {
  count             = 2
  vpc_id            = aws_vpc.database.id
  cidr_block        = "10.95.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_db_subnet_group" "database" {
  name        = "local-database"
  description = "Database ${var.environment}"
  subnet_ids  = aws_subnet.database[*].id
  tags        = { Environment = var.environment }
}
resource "aws_db_parameter_group" "database" {
  name        = "local-postgres"
  family      = "postgres16"
  description = "PostgreSQL development settings"
  parameter {
    name         = "max_connections"
    value        = var.max_connections
    apply_method = "pending-reboot"
  }
  dynamic "parameter" {
    for_each = var.log_statement == "remove" ? [] : [var.log_statement]
    content {
      name         = "log_statement"
      value        = parameter.value
      apply_method = "immediate"
    }
  }
  tags = { Environment = var.environment }
}
output "subnet_group_arn" { value = aws_db_subnet_group.database.arn }
output "parameter_group_arn" { value = aws_db_parameter_group.database.arn }
variable "database_password" {
  default   = "terraform-local-password"
  sensitive = true
}
variable "database_protected" { default = false }
resource "aws_security_group" "database" {
  name   = "local-postgres"
  vpc_id = aws_vpc.database.id
}
variable "replace_security_group" { default = false }
resource "aws_security_group" "replacement" {
  name   = "local-postgres-replacement"
  vpc_id = aws_vpc.database.id
}
resource "aws_db_instance" "database" {
  identifier              = "local-postgres"
  engine                  = "postgres"
  engine_version          = "16"
  instance_class          = "db.t3.micro"
  allocated_storage       = 20
  db_name                 = "app"
  username                = "developer"
  password                = var.database_password
  db_subnet_group_name    = aws_db_subnet_group.database.name
  parameter_group_name    = aws_db_parameter_group.database.name
  vpc_security_group_ids  = [var.replace_security_group ? aws_security_group.replacement.id : aws_security_group.database.id]
  backup_retention_period = 0
  skip_final_snapshot     = true
  deletion_protection     = var.database_protected
  apply_immediately       = true
  tags                    = { Environment = var.environment }
}
output "database_endpoint" { value = aws_db_instance.database.endpoint }
output "database_arn" { value = aws_db_instance.database.arn }

# AWS creates this shared role when the first database is provisioned.
data "aws_iam_role" "database" {
  count      = contains(keys(var.service_endpoints), "iam") ? 1 : 0
  name       = "AWSServiceRoleForRDS"
  depends_on = [aws_db_instance.database]
}
output "service_role_arn" { value = try(data.aws_iam_role.database[0].arn, null) }
