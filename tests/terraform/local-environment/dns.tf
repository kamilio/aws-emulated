resource "aws_route53_zone" "app" {
  name = "local.example.test"
  vpc {
    vpc_id     = aws_vpc.app.id
    vpc_region = "us-east-1"
  }
}
resource "aws_acm_certificate" "app" {
  domain_name       = "api.local.example.test"
  validation_method = "DNS"
  key_algorithm     = "RSA_2048"
}
resource "aws_route53_record" "validation" {
  for_each = {
    for option in aws_acm_certificate.app.domain_validation_options : option.domain_name => {
      name  = option.resource_record_name
      type  = option.resource_record_type
      value = option.resource_record_value
    }
  }
  zone_id = aws_route53_zone.app.zone_id
  name    = each.value.name
  type    = each.value.type
  ttl     = 60
  records = [each.value.value]
}
resource "aws_acm_certificate_validation" "app" {
  certificate_arn         = aws_acm_certificate.app.arn
  validation_record_fqdns = [for record in aws_route53_record.validation : record.fqdn]
}
resource "aws_route53_record" "app" {
  zone_id = aws_route53_zone.app.zone_id
  name    = "api.local.example.test"
  type    = "A"
  alias {
    name                   = aws_lb.app.dns_name
    zone_id                = aws_lb.app.zone_id
    evaluate_target_health = true
  }
}
output "hostname" { value = aws_route53_record.app.fqdn }
output "certificate_arn" { value = aws_acm_certificate.app.arn }
output "zone_id" { value = aws_route53_zone.app.zone_id }
