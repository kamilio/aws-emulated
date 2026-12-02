terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoints" { type = map(string) }
variable "revision" { default = "one" }
variable "replacement" { default = false }
variable "ttl" { default = 60 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "000000000000"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2     = var.endpoints["ec2"]
    route53 = var.endpoints["route53"]
  }
}
provider "aws" {
  alias                       = "other"
  region                      = "eu-west-1"
  access_key                  = "000000000000"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2     = var.endpoints["ec2"]
    route53 = var.endpoints["route53"]
  }
}
resource "aws_vpc" "primary" { cidr_block = "10.91.0.0/16" }
resource "aws_vpc" "other" {
  provider   = aws.other
  count      = 2
  cidr_block = "10.${92 + count.index}.0.0/16"
}
resource "aws_route53_zone" "app" {
  name    = "independent.internal"
  comment = "Private DNS ${var.revision}"
  tags    = { Revision = var.revision }
  vpc { vpc_id = aws_vpc.primary.id }
  # Route 53's provider requires this when a separate association resource owns
  # additional VPCs alongside the inline association used to create the zone.
  lifecycle { ignore_changes = [vpc] }
}
resource "aws_route53_zone_association" "other" {
  zone_id    = aws_route53_zone.app.zone_id
  vpc_id     = aws_vpc.other[var.replacement ? 1 : 0].id
  vpc_region = "eu-west-1"
}
data "aws_route53_zone" "selected" {
  name         = aws_route53_zone.app.name
  private_zone = true
  vpc_id       = aws_vpc.primary.id
}
resource "aws_route53_record" "app" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "app.independent.internal"
  type    = "A"
  ttl     = var.ttl
  records = [var.replacement ? "192.0.2.20" : "192.0.2.10"]
}
output "zone" { value = aws_route53_zone.app.zone_id }
output "selected" { value = data.aws_route53_zone.selected.zone_id }
output "primary" { value = aws_vpc.primary.id }
output "other" { value = aws_vpc.other[*].id }
output "association" { value = aws_route53_zone_association.other.id }
