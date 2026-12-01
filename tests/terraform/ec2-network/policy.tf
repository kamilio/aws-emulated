variable "private_reference" { default = true }
variable "private_access" { default = true }
variable "block_private_tcp" { default = false }
resource "aws_network_acl" "app" {
  vpc_id = aws_vpc.app.id
  dynamic "ingress" {
    for_each = var.ipv6 ? [true] : []
    content {
      protocol        = "-1"
      rule_no         = 101
      action          = "allow"
      ipv6_cidr_block = "::/0"
      from_port       = 0
      to_port         = 0
    }
  }
  dynamic "ingress" {
    for_each = var.ipv6 ? [true] : []
    content {
      protocol        = "tcp"
      rule_no         = 51
      action          = var.block_private_tcp ? "deny" : "allow"
      ipv6_cidr_block = aws_vpc.app.ipv6_cidr_block
      from_port       = 8080
      to_port         = 8080
    }
  }
  dynamic "egress" {
    for_each = var.ipv6 ? [true] : []
    content {
      protocol        = "-1"
      rule_no         = 101
      action          = "allow"
      ipv6_cidr_block = "::/0"
      from_port       = 0
      to_port         = 0
    }
  }
  ingress {
    protocol   = "-1"
    rule_no    = 100
    action     = "allow"
    cidr_block = "0.0.0.0/0"
    from_port  = 0
    to_port    = 0
  }
  ingress {
    protocol   = "tcp"
    rule_no    = 50
    action     = var.block_private_tcp ? "deny" : "allow"
    cidr_block = aws_vpc.app.cidr_block
    from_port  = 8080
    to_port    = 8080
  }
  egress {
    protocol   = "-1"
    rule_no    = 100
    action     = "allow"
    cidr_block = "0.0.0.0/0"
    from_port  = 0
    to_port    = 0
  }
}
resource "aws_network_acl_association" "app" {
  network_acl_id = aws_network_acl.app.id
  subnet_id      = aws_subnet.app["two"].id
}
output "network_acl_id" { value = aws_network_acl.app.id }
