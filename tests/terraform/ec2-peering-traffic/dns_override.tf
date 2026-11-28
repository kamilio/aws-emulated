resource "aws_vpc" "requester" { enable_dns_hostnames = true }
resource "aws_vpc" "accepter" { enable_dns_hostnames = true }
