terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "internet_route" { default = true }
variable "use_nat" { default = true }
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
resource "aws_vpc" "app" { cidr_block = "10.93.0.0/16" }
resource "aws_subnet" "app" {
  count                   = 2
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.93.${count.index}.0/24"
  map_public_ip_on_launch = count.index == 0
}
resource "aws_security_group" "app" { vpc_id = aws_vpc.app.id }
resource "aws_vpc_security_group_ingress_rule" "host" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}
resource "aws_vpc_security_group_ingress_rule" "private" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = aws_vpc.app.cidr_block
}
resource "aws_vpc_security_group_egress_rule" "app" {
  security_group_id = aws_security_group.app.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}
resource "aws_internet_gateway" "app" { vpc_id = aws_vpc.app.id }
resource "aws_eip" "nat" { domain = "vpc" }
resource "aws_nat_gateway" "app" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.app[0].id
  depends_on    = [aws_internet_gateway.app]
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
resource "aws_route" "public" {
  count                  = var.internet_route ? 1 : 0
  route_table_id         = aws_route_table.app[0].id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.app.id
}
resource "aws_route" "private" {
  route_table_id         = aws_route_table.app[1].id
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = var.use_nat ? aws_nat_gateway.app.id : null
  gateway_id             = var.use_nat ? null : aws_internet_gateway.app.id
}
resource "aws_instance" "app" {
  count                  = 2
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.app[count.index].id
  vpc_security_group_ids = [aws_security_group.app.id]
  user_data              = file("${path.module}/user-data.sh")
  root_block_device { volume_size = 25 }
  depends_on = [aws_vpc_security_group_ingress_rule.host]
}
output "guests" {
  value = [for instance in aws_instance.app : {
    InstanceId       = instance.id
    PrivateIpAddress = instance.private_ip
    PublicIpAddress  = instance.public_ip
  }]
}
output "nat" { value = aws_nat_gateway.app.id }
output "private_table" { value = aws_route_table.app[1].id }
