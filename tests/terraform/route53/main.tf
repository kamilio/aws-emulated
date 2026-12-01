terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "revision" { default = "one" }
variable "ttl" { default = 60 }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints { route53 = var.endpoint }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_route53_zone" "app" {
  name    = "terraform.example.test"
  comment = "Local zone ${var.revision}"
  tags    = { Revision = var.revision }
}
data "aws_route53_zone" "selected" {
  name         = aws_route53_zone.app.name
  private_zone = false
}
resource "aws_route53_record" "app" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "app.${aws_route53_zone.app.name}"
  type    = "A"
  ttl     = var.ttl
  records = ["192.0.2.10", "192.0.2.11"]
}
resource "aws_route53_record" "alias" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "alias.${aws_route53_zone.app.name}"
  type    = "A"
  alias {
    zone_id                = aws_route53_zone.app.zone_id
    name                   = aws_route53_record.app.fqdn
    evaluate_target_health = false
  }
}
resource "aws_route53_record" "text" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "_text.${aws_route53_zone.app.name}"
  type    = "TXT"
  ttl     = var.ttl
  records = ["revision ${var.revision}", "quoted \\\"value\\\""]
}
resource "aws_route53_record" "cname" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "cname.${aws_route53_zone.app.name}"
  type    = "CNAME"
  ttl     = var.ttl
  records = [aws_route53_record.app.fqdn]
}
output "zone" { value = aws_route53_zone.app.zone_id }
output "selected" { value = data.aws_route53_zone.selected.zone_id }
output "address" { value = aws_route53_record.app.fqdn }

variable "blue_weight" { default = 255 }
resource "aws_route53_record" "weighted" {
  for_each       = { blue = "192.0.2.21", green = "192.0.2.22" }
  zone_id        = aws_route53_zone.app.zone_id
  name           = "weighted.${aws_route53_zone.app.name}"
  type           = "A"
  ttl            = var.ttl
  records        = [each.value]
  set_identifier = each.key
  weighted_routing_policy {
    weight = each.key == "blue" ? var.blue_weight : 255 - var.blue_weight
  }
}
output "weighted_address" { value = aws_route53_record.weighted["blue"].fqdn }
