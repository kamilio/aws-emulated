terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "service_endpoints" { type = map(string) }
variable "environment" { default = "development" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "111122223333"
  secret_key                  = "local"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    ec2                      = var.service_endpoints.ec2
    kafka                    = var.service_endpoints.kafka
    resourcegroupstaggingapi = var.service_endpoints.resourcegroupstaggingapi
  }
  default_tags { tags = { Environment = var.environment, Project = "tagged-compute" } }
}
resource "aws_vpc" "app" { cidr_block = "10.127.0.0/16" }
resource "aws_subnet" "app" {
  count             = 2
  vpc_id            = aws_vpc.app.id
  cidr_block        = "10.127.${count.index}.0/24"
  availability_zone = "us-east-1${count.index == 0 ? "a" : "b"}"
}
resource "aws_security_group" "app" {
  name        = "tagged-compute"
  description = "Local tagged Kafka"
  vpc_id      = aws_vpc.app.id
}
resource "aws_msk_configuration" "app" {
  name              = "tagged-compute"
  kafka_versions    = ["3.9.x"]
  server_properties = "auto.create.topics.enable=true\n"
}
resource "aws_msk_cluster" "app" {
  cluster_name           = "tagged-compute"
  kafka_version          = "3.9.x"
  number_of_broker_nodes = 2
  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = aws_subnet.app[*].id
    security_groups = [aws_security_group.app.id]
  }
  configuration_info {
    arn      = aws_msk_configuration.app.arn
    revision = aws_msk_configuration.app.latest_revision
  }
}
data "aws_resourcegroupstaggingapi_resources" "app" {
  resource_type_filters = ["ec2:vpc", "ec2:subnet", "ec2:security-group", "kafka:cluster"]
  tag_filter {
    key    = "Environment"
    values = [var.environment]
  }
  tag_filter {
    key    = "Project"
    values = ["tagged-compute"]
  }
  depends_on = [aws_vpc.app, aws_subnet.app, aws_security_group.app, aws_msk_cluster.app]
}
output "discovered" { value = sort(data.aws_resourcegroupstaggingapi_resources.app.resource_tag_mapping_list[*].resource_arn) }
output "expected" { value = sort(concat([aws_vpc.app.arn, aws_security_group.app.arn, aws_msk_cluster.app.arn], aws_subnet.app[*].arn)) }
output "cluster_arn" { value = aws_msk_cluster.app.arn }
output "vpc_id" { value = aws_vpc.app.id }
