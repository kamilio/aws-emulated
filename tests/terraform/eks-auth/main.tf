terraform {
  required_providers {
    aws        = { source = "hashicorp/aws", version = "= 6.74.0" }
    kubernetes = { source = "hashicorp/kubernetes", version = "= 3.6.0" }
  }
}
variable "endpoint" { type = string }
variable "label" { default = "initial" }
variable "cluster_label" { default = "initial" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "000000000000"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  default_tags { tags = { project = "local-kubernetes" } }
  endpoints {
    ec2 = var.endpoint
    eks = var.endpoint
    sts = var.endpoint
  }
}
resource "aws_vpc" "app" { cidr_block = "10.80.0.0/16" }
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
  name     = "app"
  role_arn = "arn:aws:iam::000000000000:role/cluster"
  version  = "1.35"
  vpc_config {
    subnet_ids         = aws_subnet.app[*].id
    security_group_ids = [aws_security_group.app.id]
  }
  tags = { stage = var.cluster_label }
}
data "aws_eks_cluster" "app" { name = aws_eks_cluster.app.name }
output "endpoint" { value = data.aws_eks_cluster.app.endpoint }
output "ca" { value = data.aws_eks_cluster.app.certificate_authority[0].data }
output "arn" { value = aws_eks_cluster.app.arn }

data "aws_eks_cluster_auth" "app" { name = aws_eks_cluster.app.name }
provider "kubernetes" {
  host                   = aws_eks_cluster.app.endpoint
  cluster_ca_certificate = base64decode(aws_eks_cluster.app.certificate_authority[0].data)
  token                  = data.aws_eks_cluster_auth.app.token
}
resource "kubernetes_namespace_v1" "app" {
  metadata { name = "application" }
}
resource "kubernetes_config_map_v1" "app" {
  metadata {
    name      = "settings"
    namespace = kubernetes_namespace_v1.app.metadata[0].name
  }
  data = { environment = var.label }
}
output "namespace_uid" { value = kubernetes_namespace_v1.app.metadata[0].uid }
