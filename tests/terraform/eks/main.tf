terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "label" { default = "initial" }
variable "protect" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "000000000000"
  secret_key                  = "local"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  default_tags { tags = { project = "local-kubernetes" } }
  endpoints {
    ec2     = lookup(var.service_endpoints, "ec2", var.endpoint)
    eks     = lookup(var.service_endpoints, "eks", var.endpoint)
    iam     = lookup(var.service_endpoints, "iam", var.endpoint)
    sts     = lookup(var.service_endpoints, "sts", var.endpoint)
    route53 = lookup(var.service_endpoints, "route53", var.endpoint)
  }
}
resource "aws_vpc" "app" {
  cidr_block           = "10.80.0.0/16"
  enable_dns_hostnames = true
}
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.80.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_security_group" "app" {
  name   = "eks"
  vpc_id = aws_vpc.app.id
}
resource "aws_eks_cluster" "app" {
  name                = "app"
  role_arn            = "arn:aws:iam::000000000000:role/cluster"
  version             = "1.35"
  deletion_protection = var.protect
  vpc_config {
    subnet_ids         = aws_subnet.app[*].id
    security_group_ids = [aws_security_group.app.id]
  }
  tags = { stage = var.label }
}
data "aws_eks_cluster" "app" { name = aws_eks_cluster.app.name }
output "endpoint" { value = data.aws_eks_cluster.app.endpoint }
output "ca" { value = data.aws_eks_cluster.app.certificate_authority[0].data }
output "arn" { value = aws_eks_cluster.app.arn }

resource "aws_iam_openid_connect_provider" "cluster" {
  url            = aws_eks_cluster.app.identity[0].oidc[0].issuer
  client_id_list = ["sts.amazonaws.com"]
}
resource "aws_iam_role" "pod" {
  name = "eks-pod"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.cluster.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = { StringEquals = {
        "${replace(aws_eks_cluster.app.identity[0].oidc[0].issuer, "https://", "")}:aud" = "sts.amazonaws.com"
        "${replace(aws_eks_cluster.app.identity[0].oidc[0].issuer, "https://", "")}:sub" = "system:serviceaccount:default:app"
      } }
    }]
  })
}
output "oidc_issuer" { value = aws_eks_cluster.app.identity[0].oidc[0].issuer }
output "oidc_provider" { value = aws_iam_openid_connect_provider.cluster.arn }
output "pod_role" { value = aws_iam_role.pod.arn }

resource "aws_route53_zone" "app" {
  name = "terraform.eks.private.test"
  vpc { vpc_id = aws_vpc.app.id }
}
resource "aws_route53_record" "app" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "app.terraform.eks.private.test"
  type    = "A"
  ttl     = 0
  records = [var.label == "initial" ? "192.0.2.40" : "192.0.2.41"]
}
output "zone_id" { value = aws_route53_zone.app.zone_id }
