terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.70.0" }
  }
}
variable "endpoint" { default = "http://127.0.0.1:4566" }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "revision" { default = "one" }
variable "ttl" { default = 60 }
variable "address" { default = "192.0.2.10" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2              = lookup(var.service_endpoints, "ec2", var.endpoint)
    servicediscovery = lookup(var.service_endpoints, "servicediscovery", var.endpoint)
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_vpc" "app" { cidr_block = "10.85.0.0/16" }
resource "aws_service_discovery_http_namespace" "http" {
  name        = "terraform-http"
  description = "HTTP namespace ${var.revision}"
  tags        = { Revision = var.revision }
}
resource "aws_service_discovery_private_dns_namespace" "private" {
  name        = "terraform.internal"
  description = "Private namespace ${var.revision}"
  vpc         = aws_vpc.app.id
  tags        = { Revision = var.revision }
}
resource "aws_service_discovery_public_dns_namespace" "public" {
  name        = "terraform.example.test"
  description = "Public namespace ${var.revision}"
  tags        = { Revision = var.revision }
}
resource "aws_service_discovery_service" "http" {
  name         = "worker"
  namespace_id = aws_service_discovery_http_namespace.http.id
  description  = "HTTP worker ${var.revision}"
  type         = "HTTP"
  tags         = { Revision = var.revision }
}
resource "aws_service_discovery_service" "private" {
  name        = "api"
  description = "Private API ${var.revision}"
  dns_config {
    namespace_id   = aws_service_discovery_private_dns_namespace.private.id
    routing_policy = "MULTIVALUE"
    dns_records {
      ttl  = var.ttl
      type = "A"
    }
  }
  health_check_custom_config { failure_threshold = 1 }
  tags = { Revision = var.revision }
}
resource "aws_service_discovery_service" "public" {
  name        = "db"
  description = "Public database ${var.revision}"
  dns_config {
    namespace_id   = aws_service_discovery_public_dns_namespace.public.id
    routing_policy = "WEIGHTED"
    dns_records {
      ttl  = var.ttl
      type = "SRV"
    }
  }
  tags = { Revision = var.revision }
}
resource "aws_service_discovery_instance" "http" {
  instance_id = "worker-one"
  service_id  = aws_service_discovery_service.http.id
  attributes  = { stage = var.revision }
}
resource "aws_service_discovery_instance" "private" {
  instance_id = "api-one"
  service_id  = aws_service_discovery_service.private.id
  attributes = {
    AWS_INSTANCE_IPV4 = var.address
    stage             = var.revision
  }
}
resource "aws_service_discovery_instance" "public" {
  instance_id = "db-one"
  service_id  = aws_service_discovery_service.public.id
  attributes = {
    AWS_INSTANCE_IPV4 = var.address
    AWS_INSTANCE_PORT = "5432"
    stage             = var.revision
  }
}
output "namespaces" {
  value = { http = aws_service_discovery_http_namespace.http.id, private = aws_service_discovery_private_dns_namespace.private.id, public = aws_service_discovery_public_dns_namespace.public.id }
}
output "services" {
  value = { http = aws_service_discovery_service.http.id, private = aws_service_discovery_service.private.id, public = aws_service_discovery_service.public.id }
}
output "instances" {
  value = { http = aws_service_discovery_instance.http.instance_id, private = aws_service_discovery_instance.private.instance_id, public = aws_service_discovery_instance.public.instance_id }
}
output "vpc" { value = aws_vpc.app.id }
