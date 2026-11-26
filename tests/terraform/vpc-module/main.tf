terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "single_nat" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "6.9.0"

  name               = "local-production"
  cidr               = "10.229.0.0/16"
  azs                = ["us-east-1a", "us-east-1b"]
  public_subnets     = ["10.229.1.0/24", "10.229.2.0/24"]
  private_subnets    = ["10.229.11.0/24", "10.229.12.0/24"]
  enable_nat_gateway = true
  single_nat_gateway = var.single_nat
  tags               = { Environment = var.environment }
}
output "vpc" { value = module.vpc.vpc_id }
output "public_subnets" { value = module.vpc.public_subnets }
output "private_subnets" { value = module.vpc.private_subnets }
output "nat_gateways" { value = module.vpc.natgw_ids }
output "nat_addresses" { value = module.vpc.nat_public_ips }

output "nat_allocations" { value = module.vpc.nat_ids }
output "default_acl" { value = module.vpc.default_network_acl_id }
