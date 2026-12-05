terraform {
  required_providers { aws = { source = "hashicorp/aws", version = "= 6.74.0" } }
}
variable "iam_endpoint" { type = string }
variable "sts_endpoint" { type = string }
variable "kms_endpoint" { type = string }
variable "allow_send" { default = true }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    iam = var.iam_endpoint
    sts = var.sts_endpoint
    kms = var.kms_endpoint
  }
}
locals { queue_arn = "arn:aws:sqs:us-east-1:000000000000:authorized-jobs" }
resource "aws_iam_user" "worker" {
  name                 = "queue-worker"
  tags                 = { Team = "development" }
  permissions_boundary = aws_iam_policy.boundary.arn
}
resource "aws_iam_policy" "boundary" {
  name   = "queue-worker-boundary"
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sqs:*", Resource = local.queue_arn }] })
}
resource "aws_iam_access_key" "worker" { user = aws_iam_user.worker.name }
resource "aws_iam_user_policy" "worker" {
  name = "queue-access"
  user = aws_iam_user.worker.name
  policy = jsonencode({ Version = "2012-10-17", Statement = concat(
    [{ Effect = "Allow", Action = "sqs:*", Resource = local.queue_arn }],
    var.allow_send ? [] : [{ Effect = "Deny", Action = "sqs:SendMessage", Resource = local.queue_arn }]
  ) })
}
resource "aws_kms_key" "queue" { description = "Independent queue encryption" }
resource "aws_iam_role" "sender" {
  name               = "queue-sender"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = ["sts:AssumeRole", "sts:TagSession", "sts:SetSourceIdentity"], Principal = { AWS = "arn:aws:iam::000000000000:root" } }] })
}
resource "aws_iam_role_policy" "sender" {
  role   = aws_iam_role.sender.name
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sqs:SendMessage", Resource = local.queue_arn, Condition = { StringEquals = { "aws:PrincipalTag/Team" = "development", "aws:SourceIdentity" = "local-worker" } } }] })
}
output "role" { value = aws_iam_role.sender.arn }
output "access_key" { value = aws_iam_access_key.worker.id }
output "secret" {
  value     = aws_iam_access_key.worker.secret
  sensitive = true
}

output "kms_key_arn" { value = aws_kms_key.queue.arn }
