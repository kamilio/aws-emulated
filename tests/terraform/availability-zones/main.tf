terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "zone" { default = "us-east-1b" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
}
data "aws_availability_zones" "selected" {
  state = "available"
  filter {
    name   = "zone-name"
    values = ["us-east-1b", "us-east-1c"]
  }
  filter {
    name   = "zone-type"
    values = ["availability-zone"]
  }
}
data "aws_availability_zone" "name" { name = var.zone }
data "aws_availability_zone" "id" { zone_id = data.aws_availability_zone.name.zone_id }
resource "aws_vpc" "app" { cidr_block = "10.221.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id               = aws_vpc.app.id
  cidr_block           = "10.221.1.0/24"
  availability_zone_id = data.aws_availability_zone.id.zone_id
}
output "names" { value = data.aws_availability_zones.selected.names }
output "zone_ids" { value = data.aws_availability_zones.selected.zone_ids }
output "zone" { value = data.aws_availability_zone.id.name }
output "zone_id" { value = data.aws_availability_zone.name.zone_id }
output "subnet" { value = aws_subnet.app.id }
output "vpc" { value = aws_vpc.app.id }
