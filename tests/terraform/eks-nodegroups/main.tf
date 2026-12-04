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
variable "label" { default = "initial" }
variable "desired" { default = 1 }
variable "worker_tag" { default = "initial" }
variable "manage_logs" { default = false }
variable "control_plane_logs" {
  type    = set(string)
  default = []
}
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "000000000000"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  default_tags { tags = { project = "local-kubernetes" } }
  endpoints {
    autoscaling    = lookup(var.service_endpoints, "autoscaling", var.endpoint)
    ec2            = lookup(var.service_endpoints, "ec2", var.endpoint)
    eks            = lookup(var.service_endpoints, "eks", var.endpoint)
    sts            = lookup(var.service_endpoints, "sts", var.endpoint)
    iam            = lookup(var.service_endpoints, "iam", var.endpoint)
    cloudwatchlogs = lookup(var.service_endpoints, "logs", var.endpoint)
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
resource "aws_cloudwatch_log_group" "runtime" {
  for_each          = var.manage_logs ? toset(["cluster", "nodegroup/workers"]) : toset([])
  name              = "/aws/eks/app/${each.key}"
  retention_in_days = var.label == "initial" ? 1 : 7
  tags              = { stage = var.label }
}
resource "aws_cloudwatch_log_group" "application" {
  count             = var.manage_logs ? 1 : 0
  name              = "/aws/containerinsights/app/application"
  retention_in_days = var.label == "initial" ? 1 : 7
  tags              = { stage = var.label }
}
resource "aws_eks_cluster" "app" {
  depends_on                = [aws_cloudwatch_log_group.runtime, aws_cloudwatch_log_group.application]
  enabled_cluster_log_types = var.control_plane_logs
  name                      = "app"
  role_arn                  = "arn:aws:iam::000000000000:role/cluster"
  version                   = "1.35"
  vpc_config {
    subnet_ids         = aws_subnet.app[*].id
    security_group_ids = [aws_security_group.app.id]
  }
  access_config {
    authentication_mode                         = "API_AND_CONFIG_MAP"
    bootstrap_cluster_creator_admin_permissions = true
  }
}
data "aws_eks_cluster" "app" { name = aws_eks_cluster.app.name }
output "endpoint" { value = data.aws_eks_cluster.app.endpoint }
output "ca" { value = data.aws_eks_cluster.app.certificate_authority[0].data }
output "arn" { value = aws_eks_cluster.app.arn }

provider "kubernetes" {
  host                   = aws_eks_cluster.app.endpoint
  cluster_ca_certificate = base64decode(aws_eks_cluster.app.certificate_authority[0].data)
  # Refresh credentials during slow VM boots and image pulls.
  exec {
    api_version = "client.authentication.k8s.io/v1beta1"
    command     = "aws"
    args        = ["eks", "get-token", "--cluster-name", "app", "--region", "us-east-1", "--output", "json"]
    env = {
      AWS_ACCESS_KEY_ID         = "000000000000"
      AWS_SECRET_ACCESS_KEY     = "test"
      AWS_SESSION_TOKEN         = ""
      AWS_ENDPOINT_URL_STS      = lookup(var.service_endpoints, "sts", var.endpoint)
      AWS_EC2_METADATA_DISABLED = "true"
    }
  }
}
resource "aws_iam_role" "workers" {
  name = "workers"
  path = "/eks/"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ec2.amazonaws.com" } }]
  })
}
resource "aws_eks_node_group" "workers" {
  cluster_name    = aws_eks_cluster.app.name
  node_group_name = "workers"
  node_role_arn   = aws_iam_role.workers.arn
  subnet_ids      = aws_subnet.app[*].id
  instance_types  = ["t3.medium"]
  ami_type        = "AL2023_x86_64_STANDARD"
  capacity_type   = "ON_DEMAND"
  disk_size       = 20
  scaling_config {
    desired_size = var.desired
    min_size     = 0
    max_size     = 3
  }
  labels = { stage = var.label }
  taint {
    key    = "dedicated"
    value  = var.label
    effect = "NO_SCHEDULE"
  }
  update_config { max_unavailable = 1 }
  tags = { stage = var.label }
}
data "aws_eks_node_group" "workers" {
  cluster_name    = aws_eks_cluster.app.name
  node_group_name = aws_eks_node_group.workers.node_group_name
}
data "aws_eks_node_groups" "app" {
  cluster_name = aws_eks_cluster.app.name
  depends_on   = [aws_eks_node_group.workers]
}
resource "kubernetes_deployment_v1" "app" {
  metadata { name = "workload" }
  spec {
    replicas = 1
    selector { match_labels = { app = "workload" } }
    template {
      metadata { labels = { app = "workload" } }
      spec {
        service_account_name             = kubernetes_service_account_v1.workload.metadata[0].name
        node_selector                    = { "eks.amazonaws.com/nodegroup" = aws_eks_node_group.workers.node_group_name }
        termination_grace_period_seconds = 1
        toleration {
          key      = "dedicated"
          operator = "Equal"
          value    = var.label
          effect   = "NoSchedule"
        }
        init_container {
          name    = "identity"
          image   = "public.ecr.aws/lambda/python:3.11"
          command = ["/var/lang/bin/python3.11", "-c", "import boto3,json; s=boto3.Session(); print(json.dumps({'arn':s.client('sts').get_caller_identity()['Arn'],'method':s.get_credentials().method}),flush=True)"]
        }
        container {
          name    = "app"
          image   = "public.ecr.aws/docker/library/busybox:1.37"
          command = ["sh", "-c", "echo terraform-workers; sleep 86400"]
        }
      }
    }
  }
}
output "nodegroup_arn" { value = data.aws_eks_node_group.workers.arn }
output "nodegroups" { value = data.aws_eks_node_groups.app.names }
output "deployment_uid" { value = kubernetes_deployment_v1.app.metadata[0].uid }

data "aws_autoscaling_group" "workers" {
  depends_on = [aws_eks_node_group.workers]
  name       = aws_eks_node_group.workers.resources[0].autoscaling_groups[0].name
}
data "aws_instances" "workers" {
  depends_on = [aws_eks_node_group.workers]
  filter {
    name   = "tag:aws:autoscaling:groupName"
    values = [data.aws_autoscaling_group.workers.name]
  }
  instance_state_names = ["running"]
}
output "worker_instance_ids" { value = data.aws_instances.workers.ids }
output "worker_asg" { value = data.aws_autoscaling_group.workers.name }
output "worker_template" { value = data.aws_autoscaling_group.workers.launch_template[0].id }

resource "aws_autoscaling_group_tag" "workers" {
  autoscaling_group_name = aws_eks_node_group.workers.resources[0].autoscaling_groups[0].name
  tag {
    key                 = "worker-purpose"
    value               = var.worker_tag
    propagate_at_launch = true
  }
}

resource "aws_iam_openid_connect_provider" "cluster" {
  url            = aws_eks_cluster.app.identity[0].oidc[0].issuer
  client_id_list = ["sts.amazonaws.com"]
}
resource "aws_iam_role" "workload" {
  name = "workload"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.cluster.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = { StringEquals = {
        "${replace(aws_eks_cluster.app.identity[0].oidc[0].issuer, "https://", "")}:aud" = "sts.amazonaws.com"
        "${replace(aws_eks_cluster.app.identity[0].oidc[0].issuer, "https://", "")}:sub" = "system:serviceaccount:default:workload"
      } }
    }]
  })
}
resource "kubernetes_service_account_v1" "workload" {
  metadata {
    name        = "workload"
    annotations = { "eks.amazonaws.com/role-arn" = aws_iam_role.workload.arn }
  }
}

data "aws_security_group" "cluster" {
  id = aws_eks_cluster.app.vpc_config[0].cluster_security_group_id
}
resource "aws_vpc_security_group_ingress_rule" "cluster" {
  security_group_id = data.aws_security_group.cluster.id
  cidr_ipv4         = "10.90.0.0/16"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  description       = "Local application clients"
}
resource "aws_ec2_tag" "cluster" {
  resource_id = data.aws_security_group.cluster.id
  key         = "application"
  value       = var.label
}
output "cluster_security_group" { value = data.aws_security_group.cluster.id }
output "cluster_security_rule" { value = aws_vpc_security_group_ingress_rule.cluster.security_group_rule_id }
