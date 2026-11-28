terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "tcp_timeout" { default = 60 }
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
resource "aws_vpc" "app" { cidr_block = "10.94.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id     = aws_vpc.app.id
  cidr_block = "10.94.0.0/24"
}
resource "aws_network_interface" "app" {
  subnet_id = aws_subnet.app.id
  connection_tracking_specification {
    tcp_established_timeout = var.tcp_timeout
  }
}
resource "aws_launch_template" "app" {
  name          = "tracking"
  image_id      = "ami-00000000000000001"
  instance_type = "t3.micro"
  network_interfaces {
    device_index = 0
    subnet_id    = aws_subnet.app.id
    connection_tracking_specification {
      tcp_established_timeout = var.tcp_timeout
      udp_timeout             = 45
      udp_stream_timeout      = 90
    }
  }
}
output "interface" { value = aws_network_interface.app.id }
output "template" { value = aws_launch_template.app.id }
