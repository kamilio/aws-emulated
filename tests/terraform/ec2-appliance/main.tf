terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "appliance_check" { default = false }
variable "unavailable_target" { default = false }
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
}
resource "aws_vpc" "app" { cidr_block = "10.96.0.0/16" }
resource "aws_subnet" "app" {
  count                   = 3
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.96.${count.index}.0/24"
  map_public_ip_on_launch = true
}
resource "aws_security_group" "app" { vpc_id = aws_vpc.app.id }
resource "aws_vpc_security_group_ingress_rule" "private" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "-1"
  cidr_ipv4         = aws_vpc.app.cidr_block
}
resource "aws_vpc_security_group_ingress_rule" "host" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}
resource "aws_vpc_security_group_egress_rule" "app" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}
resource "aws_instance" "app" {
  count                  = 3
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.app[count.index].id
  vpc_security_group_ids = [aws_security_group.app.id]
  source_dest_check      = count.index == 2 ? var.appliance_check : true
  user_data              = file("${path.module}/${count.index == 2 ? "appliance" : "app"}-user-data.sh")
  root_block_device { volume_size = 25 }
  depends_on = [aws_vpc_security_group_ingress_rule.host]
}
resource "aws_network_interface" "unused" {
  subnet_id       = aws_subnet.app[2].id
  security_groups = [aws_security_group.app.id]
}
resource "aws_route_table" "app" {
  count  = 2
  vpc_id = aws_vpc.app.id
}
resource "aws_route_table_association" "app" {
  count          = 2
  subnet_id      = aws_subnet.app[count.index].id
  route_table_id = aws_route_table.app[count.index].id
}
resource "aws_route" "appliance" {
  count                  = 2
  route_table_id         = aws_route_table.app[count.index].id
  destination_cidr_block = aws_subnet.app[1 - count.index].cidr_block
  network_interface_id   = var.unavailable_target ? aws_network_interface.unused.id : aws_instance.app[2].primary_network_interface_id
}
output "guests" {
  value = [for instance in aws_instance.app : {
    InstanceId       = instance.id
    PrivateIpAddress = instance.private_ip
    PublicIpAddress  = instance.public_ip
  }]
}
output "routes" { value = aws_route.appliance[*].id }
output "tables" { value = aws_route_table.app[*].id }
