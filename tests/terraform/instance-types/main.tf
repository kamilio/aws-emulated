terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "memory" { default = "2048" }
variable "family" { default = "t3.*" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}
data "aws_ec2_instance_types" "selected" {
  filter {
    name   = "instance-type"
    values = [var.family]
  }
  filter {
    name   = "memory-info.size-in-mib"
    values = [var.memory]
  }
  filter {
    name   = "processor-info.supported-architecture"
    values = ["x86_64"]
  }
  filter {
    name   = "supported-usage-class"
    values = ["on-demand"]
  }
}
data "aws_ec2_instance_type" "selected" { instance_type = one(data.aws_ec2_instance_types.selected.instance_types) }
data "aws_ec2_instance_types" "arm" {
  filter {
    name   = "processor-info.supported-architecture"
    values = ["arm64"]
  }
}
output "types" { value = data.aws_ec2_instance_types.selected.instance_types }
output "arm" { value = data.aws_ec2_instance_types.arm.instance_types }
output "memory" { value = data.aws_ec2_instance_type.selected.memory_size }
output "cpus" { value = data.aws_ec2_instance_type.selected.default_vcpus }
output "ebs_encryption" { value = data.aws_ec2_instance_type.selected.ebs_encryption_support }
output "placement" { value = data.aws_ec2_instance_type.selected.supported_placement_strategies }
data "aws_ec2_instance_type_offerings" "zones" {
  location_type = "availability-zone"
  filter {
    name   = "instance-type"
    values = data.aws_ec2_instance_types.selected.instance_types
  }
  filter {
    name   = "location"
    values = ["us-east-1b", "us-east-1c"]
  }
}
data "aws_ec2_instance_type_offering" "preferred" {
  location_type            = "availability-zone"
  preferred_instance_types = data.aws_ec2_instance_types.selected.instance_types
  filter {
    name   = "instance-type"
    values = [var.family]
  }
  filter {
    name   = "location"
    values = ["us-east-1b"]
  }
}
output "offering_types" { value = data.aws_ec2_instance_type_offerings.zones.instance_types }
output "offering_zones" { value = data.aws_ec2_instance_type_offerings.zones.locations }
output "preferred_type" { value = data.aws_ec2_instance_type_offering.preferred.instance_type }
output "preferred_zone" { value = data.aws_ec2_instance_type_offering.preferred.location }
