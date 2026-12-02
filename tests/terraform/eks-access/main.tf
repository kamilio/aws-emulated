terraform {
  required_providers {
    aws        = { source = "hashicorp/aws", version = "= 6.74.0" }
    kubernetes = { source = "hashicorp/kubernetes", version = "= 3.6.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" {
  type    = map(string)
  default = {}
}
variable "role_arn" { default = "" }
variable "label" { default = "initial" }
variable "mode" { default = "API_AND_CONFIG_MAP" }
variable "group" { default = "initial" }
variable "namespace" { default = "application" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "000000000000"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  default_tags { tags = { project = "local-kubernetes" } }
  dynamic "assume_role" {
    for_each = var.role_arn == "" ? [] : [var.role_arn]
    content {
      role_arn     = assume_role.value
      session_name = "terraform-eks"
    }
  }
  endpoints {
    ec2 = lookup(var.service_endpoints, "ec2", var.endpoint)
    eks = lookup(var.service_endpoints, "eks", var.endpoint)
    sts = lookup(var.service_endpoints, "sts", var.endpoint)
    iam = lookup(var.service_endpoints, "iam", var.endpoint)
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
  access_config {
    authentication_mode                         = var.mode
    bootstrap_cluster_creator_admin_permissions = true
  }
}
data "aws_eks_cluster" "app" { name = aws_eks_cluster.app.name }
output "endpoint" { value = data.aws_eks_cluster.app.endpoint }
output "ca" { value = data.aws_eks_cluster.app.certificate_authority[0].data }
output "arn" { value = aws_eks_cluster.app.arn }

data "aws_eks_cluster_auth" "app" { name = "app" }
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

resource "aws_iam_user" "reader" {
  name = "reader"
  path = "/teams/"
}
resource "aws_eks_access_entry" "reader" {
  cluster_name      = aws_eks_cluster.app.name
  principal_arn     = aws_iam_user.reader.arn
  kubernetes_groups = [var.group]
  user_name         = "reader:${var.group}"
  tags              = { stage = var.label }
}
resource "aws_eks_access_policy_association" "reader" {
  cluster_name  = aws_eks_cluster.app.name
  principal_arn = aws_eks_access_entry.reader.principal_arn
  policy_arn    = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSViewPolicy"
  access_scope {
    type       = "namespace"
    namespaces = [var.namespace]
  }
}
output "principal" { value = aws_iam_user.reader.arn }
output "entry" { value = aws_eks_access_entry.reader.access_entry_arn }
output "policy" { value = aws_eks_access_policy_association.reader.policy_arn }
