terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
variable "size" { default = 1 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
provider "aws" {
  alias                       = "west"
  region                      = "us-west-2"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { ec2 = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_ebs_volume" "source" {
  availability_zone = "us-east-1a"
  size              = 1
  type              = "gp3"
}
resource "aws_ebs_snapshot" "source" {
  volume_id   = aws_ebs_volume.source.id
  description = "Local disk backup"
  tags        = { Name = var.label }
}
resource "aws_ebs_snapshot_copy" "west" {
  provider           = aws.west
  source_region      = "us-east-1"
  source_snapshot_id = aws_ebs_snapshot.source.id
  description        = "Local regional copy"
  encrypted          = false
  tags               = { Name = var.label }
}
data "aws_ebs_snapshot" "source" {
  owners = ["self"]
  filter {
    name   = "snapshot-id"
    values = [aws_ebs_snapshot.source.id]
  }
}
data "aws_ebs_snapshot_ids" "west" {
  provider = aws.west
  owners   = ["self"]
  filter {
    name   = "snapshot-id"
    values = [aws_ebs_snapshot_copy.west.id]
  }
}
resource "aws_ebs_volume" "restored" {
  provider          = aws.west
  availability_zone = "us-west-2a"
  snapshot_id       = aws_ebs_snapshot_copy.west.id
  size              = var.size
  type              = "gp3"
  tags              = { Name = var.label }
}
output "source" { value = aws_ebs_volume.source.id }
output "snapshot" { value = data.aws_ebs_snapshot.source.id }
output "copy" { value = one(data.aws_ebs_snapshot_ids.west.ids) }
output "restored" { value = aws_ebs_volume.restored.id }
