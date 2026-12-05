terraform {
  required_providers {
    aws        = { source = "hashicorp/aws", version = "= 6.74.0" }
    kubernetes = { source = "hashicorp/kubernetes", version = "= 3.6.0" }
  }
}
variable "endpoint" { type = string }
variable "service_endpoints" { type = map(string) }
variable "label" { default = "initial" }
variable "protect" { default = false }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "000000000000"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  s3_use_path_style           = true
  skip_requesting_account_id  = true
  default_tags { tags = { project = "local-kubernetes" } }
  endpoints {
    ec2            = var.endpoint
    eks            = var.endpoint
    iam            = var.service_endpoints["iam"]
    sts            = var.service_endpoints["sts"]
    sqs            = var.service_endpoints["sqs"]
    s3             = var.service_endpoints["s3"]
    cloudwatchlogs = var.service_endpoints["logs"]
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

data "aws_eks_cluster_auth" "app" { name = "app" }
provider "kubernetes" {
  host                   = aws_eks_cluster.app.endpoint
  cluster_ca_certificate = base64decode(aws_eks_cluster.app.certificate_authority[0].data)
  token                  = data.aws_eks_cluster_auth.app.token
}
resource "kubernetes_service_account_v1" "app" {
  metadata {
    name        = "app"
    annotations = { "eks.amazonaws.com/role-arn" = aws_iam_role.pod.arn }
  }
}
resource "aws_sqs_queue" "app" { name = "eks-pods" }
resource "aws_s3_bucket" "app" {
  bucket        = "eks-pods"
  force_destroy = true
}
resource "aws_cloudwatch_log_group" "app" { name = "/eks-pods" }
resource "aws_iam_role_policy" "workload" {
  name = "workload-access"
  role = aws_iam_role.pod.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = "sqs:SendMessage", Resource = aws_sqs_queue.app.arn },
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.app.arn}:*" }
    ]
  })
}
resource "kubernetes_deployment_v1" "app" {
  depends_on = [aws_iam_role_policy.workload]
  metadata { name = "app" }
  spec {
    replicas = 1
    selector { match_labels = { app = "app" } }
    template {
      metadata { labels = { app = "app" } }
      spec {
        service_account_name             = kubernetes_service_account_v1.app.metadata[0].name
        termination_grace_period_seconds = 1
        init_container {
          name              = "aws"
          image             = "public.ecr.aws/lambda/python:3.11"
          image_pull_policy = "IfNotPresent"
          command           = ["/var/lang/bin/python3.11", "-c", file("${path.module}/invoke.py")]
          env {
            name  = "QUEUE"
            value = aws_sqs_queue.app.url
          }
          env {
            name  = "BUCKET"
            value = aws_s3_bucket.app.id
          }
          env {
            name  = "LOG_GROUP"
            value = aws_cloudwatch_log_group.app.name
          }
          env {
            name  = "MESSAGE"
            value = var.label
          }
        }
        container {
          name              = "app"
          image             = "public.ecr.aws/lambda/python:3.11"
          image_pull_policy = "IfNotPresent"
          command           = ["/var/lang/bin/python3.11", "-c", "import time; time.sleep(86400)"]
        }
      }
    }
  }
}
output "deployment_uid" { value = kubernetes_deployment_v1.app.metadata[0].uid }
