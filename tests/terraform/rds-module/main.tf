terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "= 6.70.0" }
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "environment" { default = "development" }
variable "statement_timeout" { default = "1000" }
variable "password_version" { default = 1 }
variable "manage_password" { default = false }
variable "password" {
  ephemeral = true
  default   = "local-module-password"
  sensitive = true
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2            = lookup(var.service_endpoints, "ec2", var.endpoint)
    rds            = var.endpoint
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
    secretsmanager = lookup(var.service_endpoints, "secretsmanager", var.endpoint)
    kms            = lookup(var.service_endpoints, "kms", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "database" { cidr_block = "10.246.0.0/16" }
resource "aws_subnet" "database" {
  count             = 2
  vpc_id            = aws_vpc.database.id
  cidr_block        = "10.246.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_security_group" "database" {
  name   = "module-postgres"
  vpc_id = aws_vpc.database.id
}
module "database" {
  source                      = "terraform-aws-modules/rds/aws"
  version                     = "7.2.2"
  identifier                  = "module-postgres"
  engine                      = "postgres"
  engine_version              = "16"
  engine_lifecycle_support    = "open-source-rds-extended-support-disabled"
  family                      = "postgres16"
  instance_class              = "db.t3.micro"
  allocated_storage           = 20
  storage_encrypted           = false
  username                    = "developer"
  db_name                     = "app"
  manage_master_user_password = var.manage_password
  password_wo                 = var.manage_password ? null : var.password
  password_wo_version         = var.password_version
  create_db_subnet_group      = true
  subnet_ids                  = aws_subnet.database[*].id
  vpc_security_group_ids      = [aws_security_group.database.id]
  backup_retention_period     = 0
  skip_final_snapshot         = true
  apply_immediately           = true
  parameters                  = [{ name = "statement_timeout", value = var.statement_timeout, apply_method = "immediate" }]
  tags                        = { Environment = var.environment }
}
output "database_arn" { value = module.database.db_instance_arn }
output "database_endpoint" { value = module.database.db_instance_endpoint }
output "parameter_group_id" { value = module.database.db_parameter_group_id }
output "subnet_group_id" { value = module.database.db_subnet_group_id }

output "secret_arn" { value = module.database.db_instance_master_user_secret_arn }
