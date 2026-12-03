terraform {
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
variable "idle_timeout" { default = 0 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    iam         = lookup(var.service_endpoints, "iam", var.endpoint)
    ec2         = lookup(var.service_endpoints, "ec2", var.endpoint)
    elasticache = var.endpoint
    sts         = lookup(var.service_endpoints, "sts", var.endpoint)
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "cache" { cidr_block = "10.82.0.0/16" }
resource "aws_subnet" "cache" {
  count             = 2
  vpc_id            = aws_vpc.cache.id
  cidr_block        = "10.82.${count.index}.0/24"
  availability_zone = ["us-east-1a", "us-east-1b"][count.index]
}
resource "aws_security_group" "cache" {
  name   = "terraform-replicated-cache"
  vpc_id = aws_vpc.cache.id
}
resource "aws_elasticache_subnet_group" "cache" {
  name       = "terraform-replicated-cache"
  subnet_ids = aws_subnet.cache[*].id
}
resource "aws_elasticache_parameter_group" "cache" {
  name   = "terraform-replicated-cache"
  family = "redis7"
  parameter {
    name  = "timeout"
    value = tostring(var.idle_timeout)
  }
}
resource "aws_elasticache_replication_group" "cache" {
  replication_group_id       = "terraform-replicated-cache"
  description                = "Application ${var.environment}"
  engine                     = "redis"
  engine_version             = "7.0"
  node_type                  = "cache.t3.micro"
  num_cache_clusters         = 3
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = false
  transit_encryption_enabled = false
  port                       = 6379
  parameter_group_name       = aws_elasticache_parameter_group.cache.name
  subnet_group_name          = aws_elasticache_subnet_group.cache.name
  security_group_ids         = [aws_security_group.cache.id]
  apply_immediately          = true
  auto_minor_version_upgrade = false
  snapshot_retention_limit   = 0
  maintenance_window         = "sun:05:00-sun:06:00"
  tags                       = { Environment = var.environment }
}
output "group" { value = aws_elasticache_replication_group.cache.id }
output "primary" { value = aws_elasticache_replication_group.cache.primary_endpoint_address }
output "reader" { value = aws_elasticache_replication_group.cache.reader_endpoint_address }
output "members" { value = aws_elasticache_replication_group.cache.member_clusters }

data "aws_iam_role" "cache" {
  count      = contains(keys(var.service_endpoints), "iam") ? 1 : 0
  name       = "AWSServiceRoleForElastiCache"
  depends_on = [aws_elasticache_replication_group.cache]
}
output "service_role_arn" { value = try(data.aws_iam_role.cache[0].arn, null) }
