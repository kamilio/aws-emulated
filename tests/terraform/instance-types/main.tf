terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "memory" { default = "2048" }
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
    values = ["t3.*"]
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
