terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "deployment" { default = "initial" }
variable "ipv6" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2     = var.endpoint
    route53 = var.endpoint
    sts     = var.endpoint
  }
}
resource "aws_vpc" "app" {
  assign_generated_ipv6_cidr_block = var.ipv6
  cidr_block                       = "10.96.0.0/16"
  enable_dns_support               = true
  enable_dns_hostnames             = true
}
resource "aws_subnet" "app" {
  for_each                        = { one = "10.96.0.0/24", two = "10.96.1.0/24" }
  vpc_id                          = aws_vpc.app.id
  cidr_block                      = each.value
  map_public_ip_on_launch         = true
  ipv6_cidr_block                 = var.ipv6 ? cidrsubnet(aws_vpc.app.ipv6_cidr_block, 8, each.key == "one" ? 0 : 1) : null
  assign_ipv6_address_on_creation = var.ipv6
}
resource "aws_security_group" "app" {
  name   = "private-network"
  vpc_id = aws_vpc.app.id
}
resource "aws_vpc_security_group_ingress_rule" "host" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}
resource "aws_vpc_security_group_ingress_rule" "private" {
  count                        = var.private_access ? 1 : 0
  security_group_id            = aws_security_group.app.id
  ip_protocol                  = "-1"
  referenced_security_group_id = var.private_reference ? aws_security_group.app.id : aws_vpc.app.default_security_group_id
}
resource "aws_vpc_security_group_egress_rule" "app" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}
resource "aws_vpc_security_group_egress_rule" "ipv6" {
  count             = var.ipv6 ? 1 : 0
  security_group_id = aws_security_group.app.id
  ip_protocol       = "-1"
  cidr_ipv6         = "::/0"
}
resource "aws_route53_zone" "app" {
  name = "network.internal"
  vpc { vpc_id = aws_vpc.app.id }
}
resource "aws_instance" "app" {
  for_each               = aws_subnet.app
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  ipv6_address_count     = var.ipv6 ? 1 : null
  subnet_id              = each.value.id
  vpc_security_group_ids = [aws_security_group.app.id]
  user_data              = file("${path.module}/user-data.sh")
  root_block_device { volume_size = 25 }
  tags       = { Deployment = var.deployment }
  depends_on = [aws_vpc_security_group_ingress_rule.host, aws_vpc_security_group_ingress_rule.private]
}
resource "aws_route53_record" "app" {
  for_each = aws_instance.app
  zone_id  = aws_route53_zone.app.zone_id
  name     = "${each.key}.network.internal"
  type     = "A"
  ttl      = 0
  records  = [each.value.private_ip]
}
output "nodes" {
  value = { for name, instance in aws_instance.app : name => {
    InstanceId       = instance.id
    PrivateIpAddress = instance.private_ip
    ipv6             = try(tolist(instance.ipv6_addresses)[0], null)
    PublicIpAddress  = instance.public_ip
    VolumeId         = instance.root_block_device[0].volume_id
    hostname         = aws_route53_record.app[name].fqdn
  } }
}
output "zone_id" { value = aws_route53_zone.app.zone_id }

output "private_rule_id" { value = try(aws_vpc_security_group_ingress_rule.private[0].id, null) }
