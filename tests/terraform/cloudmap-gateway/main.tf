terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "service_endpoints" { type = map(string) }
variable "port" { type = number }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  endpoints {
    ec2              = var.service_endpoints["ec2"]
    apigatewayv2     = var.service_endpoints["apigatewayv2"]
    servicediscovery = var.service_endpoints["servicediscovery"]
    route53          = var.service_endpoints["route53"]
    sts              = var.service_endpoints["sts"]
  }
}
resource "aws_vpc" "namespace" { cidr_block = "10.98.0.0/16" }
resource "aws_vpc" "gateway" { cidr_block = "10.99.0.0/16" }
resource "aws_subnet" "gateway" {
  count             = 2
  vpc_id            = aws_vpc.gateway.id
  cidr_block        = "10.99.${count.index}.0/24"
  availability_zone = ["us-east-1a", "us-east-1b"][count.index]
}
resource "aws_service_discovery_private_dns_namespace" "app" {
  name = "gateway.internal"
  vpc  = aws_vpc.namespace.id
}
resource "aws_route53_zone_association" "gateway" {
  zone_id = aws_service_discovery_private_dns_namespace.app.hosted_zone
  vpc_id  = aws_vpc.gateway.id
}
resource "aws_service_discovery_service" "app" {
  name = "api"
  dns_config {
    namespace_id = aws_service_discovery_private_dns_namespace.app.id
    dns_records {
      type = "SRV"
      ttl  = 5
    }
  }
}
resource "aws_service_discovery_instance" "app" {
  instance_id = "backend"
  service_id  = aws_service_discovery_service.app.id
  attributes = {
    AWS_INSTANCE_IPV4 = "127.0.0.1"
    AWS_INSTANCE_PORT = tostring(var.port)
    revision          = var.revision
  }
}
resource "aws_apigatewayv2_vpc_link" "app" {
  name               = "private-${var.revision}"
  subnet_ids         = aws_subnet.gateway[*].id
  security_group_ids = [aws_vpc.gateway.default_security_group_id]
}
resource "aws_apigatewayv2_api" "app" {
  name          = "private-${var.revision}"
  protocol_type = "HTTP"
}
resource "aws_apigatewayv2_integration" "app" {
  api_id             = aws_apigatewayv2_api.app.id
  integration_type   = "HTTP_PROXY"
  integration_method = "ANY"
  integration_uri    = "${aws_service_discovery_service.app.arn}?revision=${var.revision}"
  connection_type    = "VPC_LINK"
  connection_id      = aws_apigatewayv2_vpc_link.app.id
  depends_on         = [aws_route53_zone_association.gateway]
}
resource "aws_apigatewayv2_route" "app" {
  api_id    = aws_apigatewayv2_api.app.id
  route_key = "$default"
  target    = "integrations/${aws_apigatewayv2_integration.app.id}"
}
resource "aws_apigatewayv2_stage" "app" {
  api_id      = aws_apigatewayv2_api.app.id
  name        = "$default"
  auto_deploy = true
}
resource "aws_apigatewayv2_api" "definition" {
  version       = "1"
  name          = "definition-${var.revision}"
  protocol_type = "HTTP"
  body = jsonencode({
    openapi = "3.0.1"
    info    = { title = "definition-${var.revision}", version = "1" }
    paths = {
      "/{proxy+}" = {
        "x-amazon-apigateway-any-method" = {
          "x-amazon-apigateway-integration" = { "$ref" = "#/components/x-amazon-apigateway-integrations/app" }
        }
      }
    }
    components = {
      "x-amazon-apigateway-integrations" = {
        app = {
          type                 = "http_proxy"
          httpMethod           = "ANY"
          uri                  = "${aws_service_discovery_service.app.arn}?revision=${var.revision}"
          connectionType       = "VPC_LINK"
          connectionId         = aws_apigatewayv2_vpc_link.app.id
          payloadFormatVersion = "1.0"
        }
      }
    }
  })
  depends_on = [aws_route53_zone_association.gateway]
}
resource "aws_apigatewayv2_stage" "definition" {
  api_id      = aws_apigatewayv2_api.definition.id
  name        = "$default"
  auto_deploy = true
}
output "endpoint" { value = aws_apigatewayv2_api.app.api_endpoint }
output "definition_endpoint" { value = aws_apigatewayv2_api.definition.api_endpoint }
output "imports" {
  value = {
    "aws_apigatewayv2_api.app"                        = aws_apigatewayv2_api.app.id
    "aws_apigatewayv2_integration.app"                = "${aws_apigatewayv2_api.app.id}/${aws_apigatewayv2_integration.app.id}"
    "aws_apigatewayv2_vpc_link.app"                   = aws_apigatewayv2_vpc_link.app.id
    "aws_service_discovery_private_dns_namespace.app" = "${aws_service_discovery_private_dns_namespace.app.id}:${aws_vpc.namespace.id}"
    "aws_service_discovery_service.app"               = aws_service_discovery_service.app.id
    "aws_service_discovery_instance.app"              = "${aws_service_discovery_service.app.id}/backend"
    "aws_route53_zone_association.gateway"            = "${aws_service_discovery_private_dns_namespace.app.hosted_zone}:${aws_vpc.gateway.id}"
  }
}
