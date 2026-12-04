terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "service_endpoints" { type = string }
variable "revision" { default = "one" }
locals { endpoints = jsondecode(file(var.service_endpoints)).services }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "111111111111"
  secret_key                  = "local"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    efs = local.endpoints.efs
    ecs = local.endpoints.ecs
    sts = local.endpoints.sts
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_efs_file_system" "app" {
  creation_token = "ecs-terraform-efs"
  tags           = { Revision = var.revision }
}
resource "aws_efs_access_point" "app" {
  file_system_id = aws_efs_file_system.app.id
  posix_user {
    uid            = 2000
    gid            = 2000
    secondary_gids = [2001]
  }
  root_directory {
    path = "/application"
    creation_info {
      owner_uid   = 2000
      owner_gid   = 2000
      permissions = "2770"
    }
  }
  tags = { Revision = var.revision }
}
resource "aws_ecs_task_definition" "app" {
  family       = "terraform-efs"
  network_mode = "bridge"
  volume {
    name = "data"
    efs_volume_configuration {
      file_system_id     = aws_efs_file_system.app.id
      root_directory     = "/"
      transit_encryption = "ENABLED"
      authorization_config {
        access_point_id = aws_efs_access_point.app.id
        iam             = "DISABLED"
      }
    }
  }
  container_definitions = jsonencode([{
    name        = "app"
    image       = "docker.io/library/alpine:3.21"
    memory      = 64
    essential   = true
    user        = "3000:3000"
    entryPoint  = ["/bin/sh", "-c"]
    command     = ["if [ \"$REVISION\" = one ]; then echo terraform > /data/value; fi; grep -qx terraform /data/value && echo $REVISION > /data/revision"]
    environment = [{ name = "REVISION", value = var.revision }]
    mountPoints = [{ sourceVolume = "data", containerPath = "/data", readOnly = false }]
  }])
  tags = { Revision = var.revision }
}
output "filesystem" { value = aws_efs_file_system.app.id }
output "access" { value = aws_efs_access_point.app.id }
output "definition" { value = aws_ecs_task_definition.app.arn }
