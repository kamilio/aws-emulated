terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "discovery_file" { type = string }
variable "updated" { default = false }
locals { endpoints = jsondecode(file(var.discovery_file)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2         = local.endpoints.ec2
    elasticache = local.endpoints.elasticache
    sts         = local.endpoints.sts
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "cache" { cidr_block = "10.83.0.0/16" }
resource "aws_subnet" "cache" {
  count             = 2
  vpc_id            = aws_vpc.cache.id
  cidr_block        = cidrsubnet(aws_vpc.cache.cidr_block, 8, count.index)
  availability_zone = count.index == 0 ? "us-east-1a" : "us-east-1b"
}
resource "aws_security_group" "cache" {
  name        = "serverless-clients"
  description = "Local serverless cache clients"
  vpc_id      = aws_vpc.cache.id
}
resource "aws_elasticache_serverless_cache" "cache" {
  name                     = "terraform-serverless"
  engine                   = "redis"
  major_engine_version     = "7"
  description              = var.updated ? "Updated local cache" : "Local cache"
  subnet_ids               = aws_subnet.cache[*].id
  security_group_ids       = [aws_security_group.cache.id]
  snapshot_retention_limit = 0
  cache_usage_limits {
    data_storage {
      maximum = var.updated ? 2 : 1
      unit    = "GB"
    }
    ecpu_per_second { maximum = var.updated ? 2000 : 1000 }
  }
  tags = { Environment = var.updated ? "updated" : "development" }
}
output "name" { value = aws_elasticache_serverless_cache.cache.name }
