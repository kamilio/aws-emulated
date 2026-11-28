variable "alternate" { default = false }
resource "aws_security_group" "requester" {
  count  = 2
  vpc_id = aws_vpc.requester.id
}
resource "aws_security_group" "accepter" {
  provider = aws.peer
  vpc_id   = aws_vpc.accepter.id
}
resource "aws_security_group" "inline_peer" {
  provider = aws.peer
  vpc_id   = aws_vpc.accepter.id
  ingress {
    protocol        = "tcp"
    from_port       = 8080
    to_port         = 8080
    security_groups = ["123456789012/${aws_security_group.requester[var.alternate ? 1 : 0].id}"]
    description     = var.label
  }
  depends_on = [aws_vpc_peering_connection_accepter.app]
}
resource "aws_security_group_rule" "peer" {
  provider                 = aws.peer
  type                     = "ingress"
  security_group_id        = aws_security_group.accepter.id
  protocol                 = "tcp"
  from_port                = 8080
  to_port                  = 8080
  source_security_group_id = "123456789012/${aws_security_group.requester[var.alternate ? 1 : 0].id}"
  description              = var.label
  depends_on               = [aws_vpc_peering_connection_accepter.app]
}
output "groups" { value = [aws_security_group.requester[0].id, aws_security_group.requester[1].id, aws_security_group.accepter.id, aws_security_group.inline_peer.id] }
