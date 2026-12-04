terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "service_endpoints" { type = string }
variable "revision" { default = "one" }
variable "throughput" { default = "bursting" }
variable "protection" { default = "ENABLED" }
locals { endpoints = jsondecode(file(var.service_endpoints)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "111111111111"
  secret_key                  = "local"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    efs = local.endpoints.efs
    ec2 = local.endpoints.ec2
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_efs_file_system" "app" {
  creation_token                  = "terraform-efs"
  encrypted                       = true
  throughput_mode                 = var.throughput
  provisioned_throughput_in_mibps = var.throughput == "provisioned" ? 8 : null
  lifecycle_policy { transition_to_ia = "AFTER_30_DAYS" }
  protection { replication_overwrite = var.protection }
  tags = merge({ Revision = var.revision }, var.revision == "one" ? { Name = "app" } : {})
}
resource "aws_vpc" "app" { cidr_block = "10.70.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.70.1.0/24"
  availability_zone = "us-east-1a"
}
resource "aws_security_group" "first" {
  name   = "efs-first"
  vpc_id = aws_vpc.app.id
}
resource "aws_security_group" "second" {
  name   = "efs-second"
  vpc_id = aws_vpc.app.id
}
resource "aws_efs_mount_target" "app" {
  file_system_id  = aws_efs_file_system.app.id
  subnet_id       = aws_subnet.app.id
  security_groups = var.revision == "one" ? [aws_security_group.first.id] : [aws_security_group.second.id]
}
resource "aws_efs_access_point" "app" {
  file_system_id = aws_efs_file_system.app.id
  posix_user {
    uid            = 1000
    gid            = 1000
    secondary_gids = [1001]
  }
  root_directory {
    path = "/app"
    creation_info {
      owner_uid   = 1000
      owner_gid   = 1000
      permissions = "750"
    }
  }
  tags = merge({ Revision = var.revision }, var.revision == "one" ? { Name = "app-access" } : {})
}
resource "aws_efs_backup_policy" "app" {
  file_system_id = aws_efs_file_system.app.id
  backup_policy { status = "DISABLED" }
}
resource "aws_efs_file_system_policy" "app" {
  file_system_id = aws_efs_file_system.app.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::111111111111:root" }
      Action    = ["elasticfilesystem:ClientMount", "elasticfilesystem:ClientWrite"]
      Resource  = aws_efs_file_system.app.arn
    }]
  })
}
data "aws_efs_file_system" "app" { file_system_id = aws_efs_file_system.app.id }
data "aws_efs_access_point" "app" { access_point_id = aws_efs_access_point.app.id }
output "filesystem" { value = aws_efs_file_system.app.id }
output "mount" { value = aws_efs_mount_target.app.id }
output "access" { value = aws_efs_access_point.app.id }
