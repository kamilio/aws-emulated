terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "= 6.74.0" }
  }
}
variable "cloudfront_endpoint" { type = string }
variable "data_endpoint" { type = string }
variable "revision" { default = "one" }
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true
  endpoints {
    cloudfront              = var.cloudfront_endpoint
    cloudfrontkeyvaluestore = replace(var.data_endpoint, "127.0.0.1", "localhost.floci.io")
  }
  default_tags { tags = { Environment = "local" } }
}
resource "aws_cloudfront_key_value_store" "individual" {
  name    = "individual"
  comment = var.revision
  tags    = { Revision = var.revision }
}
resource "aws_cloudfrontkeyvaluestore_key" "route" {
  key_value_store_arn = aws_cloudfront_key_value_store.individual.arn
  key                 = "routes/index.html"
  value               = var.revision
}
resource "aws_cloudfront_key_value_store" "exclusive" {
  name    = "exclusive"
  comment = var.revision
}
resource "aws_cloudfrontkeyvaluestore_keys_exclusive" "routes" {
  key_value_store_arn = aws_cloudfront_key_value_store.exclusive.arn
  max_batch_size      = 17
  dynamic "resource_key_value_pair" {
    for_each = { for i in range(var.revision == "one" ? 41 : 31) : format("route/%03d", i) => "${var.revision}-${i}" }
    content {
      key   = resource_key_value_pair.key
      value = resource_key_value_pair.value
    }
  }
}
output "individual" { value = aws_cloudfront_key_value_store.individual.arn }
output "exclusive" { value = aws_cloudfront_key_value_store.exclusive.arn }
output "key_id" { value = aws_cloudfrontkeyvaluestore_key.route.id }
