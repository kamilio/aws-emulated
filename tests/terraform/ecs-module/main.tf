terraform {
  required_version = ">= 1.15.8"
  required_providers {
    aws  = { source = "hashicorp/aws", version = "= 6.71.0" }
    time = { source = "hashicorp/time", version = "= 0.13.1" }
  }
}
variable "endpoint" { type = string }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2                    = var.endpoint
    ecs                    = var.endpoint
    iam                    = var.endpoint
    sts                    = var.endpoint
    cloudwatchlogs         = var.endpoint
    cloudwatch             = var.endpoint
    applicationautoscaling = var.endpoint
  }
  default_tags { tags = { ManagedBy = "Terraform" } }
}
resource "aws_vpc" "app" { cidr_block = "10.245.0.0/16" }
resource "aws_subnet" "app" {
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.245.1.0/24"
  availability_zone = "us-east-1a"
}
module "cluster" {
  source                             = "terraform-aws-modules/ecs/aws//modules/cluster"
  version                            = "7.7.0"
  name                               = "local-module"
  setting                            = [{ name = "containerInsights", value = "disabled" }]
  cluster_capacity_providers         = ["FARGATE"]
  default_capacity_provider_strategy = { FARGATE = { weight = 1 } }
  tags                               = { Environment = var.environment }
}
module "service" {
  source                        = "terraform-aws-modules/ecs/aws//modules/service"
  version                       = "7.7.0"
  name                          = "app"
  cluster_arn                   = module.cluster.arn
  cpu                           = 256
  memory                        = 512
  desired_count                 = 1
  autoscaling_max_capacity      = 2
  wait_for_steady_state         = true
  availability_zone_rebalancing = "DISABLED"
  propagate_tags                = "SERVICE"
  subnet_ids                    = [aws_subnet.app.id]
  security_group_ingress_rules = {
    app = { from_port = 8080, to_port = 8080, cidr_ipv4 = "127.0.0.0/8" }
  }
  container_definitions = {
    app = {
      image        = "public.ecr.aws/lambda/python:3.11"
      essential    = true
      entrypoint   = ["python3", "-u", "-c"]
      command      = ["import http.server,os;print(os.environ['ENVIRONMENT']);http.server.HTTPServer(('0.0.0.0',8080),http.server.SimpleHTTPRequestHandler).serve_forever()"]
      environment  = [{ name = "ENVIRONMENT", value = var.environment }]
      portMappings = [{ containerPort = 8080, protocol = "tcp" }]
      healthCheck = {
        command  = ["CMD", "python3", "-c", "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8080')"]
        interval = 5
        timeout  = 10
        retries  = 3
      }
      stopTimeout                            = 2
      cloudwatch_log_group_retention_in_days = 7
    }
  }
  timeouts = { create = "3m", update = "3m", delete = "2m" }
  tags     = { Environment = var.environment }
}
output "service_arn" { value = module.service.id }
output "definition_arn" { value = module.service.task_definition_arn }
