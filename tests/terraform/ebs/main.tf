terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "size" { default = 1 }
variable "iops" { default = 3000 }
variable "throughput" { default = 125 }
variable "label" { default = "initial" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2 = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_ebs_volume" "data" {
  availability_zone = "us-east-1a"
  size              = var.size
  type              = "gp3"
  encrypted         = false
  iops              = var.iops
  throughput        = var.throughput
  tags              = { Name = var.label }
}
data "aws_ebs_volume" "data" {
  filter {
    name   = "volume-id"
    values = [aws_ebs_volume.data.id]
  }
}
output "volume_id" { value = aws_ebs_volume.data.id }
output "size" { value = data.aws_ebs_volume.data.size }
