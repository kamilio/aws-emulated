terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
variable "root_size" { default = 8 }
variable "tokens" { default = "required" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2 = var.endpoint
    iam = var.endpoint
    ssm = var.endpoint
    sts = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "app" {
  cidr_block           = "10.243.0.0/16"
  enable_dns_hostnames = true
}
resource "aws_subnet" "app" {
  vpc_id                  = aws_vpc.app.id
  cidr_block              = "10.243.1.0/24"
  availability_zone       = "us-east-1a"
  map_public_ip_on_launch = true
}
resource "aws_ssm_parameter" "ami" {
  name  = "/local/images/debian"
  type  = "String"
  value = "ami-00000000000000001"
}
module "instance" {
  source  = "terraform-aws-modules/ec2-instance/aws"
  version = "6.4.1"

  name                        = "local-module-instance"
  ami_ssm_parameter           = aws_ssm_parameter.ami.id
  instance_type               = "t3.micro"
  subnet_id                   = aws_subnet.app.id
  associate_public_ip_address = true
  user_data                   = file("${path.module}/user-data.sh")
  root_block_device = {
    size      = var.root_size
    type      = "gp3"
    encrypted = false
  }
  metadata_options = {
    http_endpoint               = "enabled"
    http_tokens                 = var.tokens
    http_put_response_hop_limit = 2
    instance_metadata_tags      = "enabled"
  }
  create_iam_instance_profile = true
  iam_role_use_name_prefix    = false
  iam_role_policies = {
    S3ReadOnly = "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess"
  }
  security_group_use_name_prefix = false
  security_group_ingress_rules = {
    app = {
      from_port   = 8080
      to_port     = 8080
      cidr_ipv4   = "127.0.0.0/8"
      description = "Local HTTP application"
    }
  }
  tags = { Environment = var.environment }
}
output "instance_id" { value = module.instance.id }
output "public_ip" { value = module.instance.public_ip }
output "volume_id" { value = module.instance.root_block_device[0].volume_id }
output "profile_arn" { value = module.instance.iam_instance_profile_arn }
output "role_name" { value = module.instance.iam_role_name }
output "security_group_id" { value = module.instance.security_group_id }
