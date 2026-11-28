variable "alternate" { default = false }
resource "aws_subnet" "requester" {
  vpc_id                  = aws_vpc.requester.id
  cidr_block              = "10.61.0.0/24"
  map_public_ip_on_launch = true
}
resource "aws_subnet" "accepter" {
  provider                = aws.peer
  vpc_id                  = aws_vpc.accepter.id
  cidr_block              = "10.62.0.0/24"
  map_public_ip_on_launch = true
}
resource "aws_security_group" "requester" {
  count  = 2
  vpc_id = aws_vpc.requester.id
}
resource "aws_security_group" "accepter" {
  provider = aws.peer
  vpc_id   = aws_vpc.accepter.id
}
resource "aws_vpc_security_group_ingress_rule" "requester_host" {
  count             = 2
  security_group_id = aws_security_group.requester[count.index].id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}
resource "aws_vpc_security_group_ingress_rule" "accepter_host" {
  provider          = aws.peer
  security_group_id = aws_security_group.accepter.id
  ip_protocol       = "tcp"
  from_port         = 8080
  to_port           = 8080
  cidr_ipv4         = "127.0.0.0/8"
}
resource "aws_vpc_security_group_egress_rule" "peer" {
  count                        = 2
  security_group_id            = aws_security_group.requester[count.index].id
  ip_protocol                  = "-1"
  referenced_security_group_id = "234567890123/${aws_security_group.accepter.id}"
  depends_on                   = [aws_vpc_peering_connection_accepter.app]
}
resource "aws_vpc_security_group_ingress_rule" "peer" {
  provider                     = aws.peer
  security_group_id            = aws_security_group.accepter.id
  ip_protocol                  = "-1"
  referenced_security_group_id = "123456789012/${aws_security_group.requester[var.alternate ? 1 : 0].id}"
  depends_on                   = [aws_vpc_peering_connection_accepter.app]
}
resource "aws_instance" "requester" {
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.requester.id
  vpc_security_group_ids = [aws_security_group.requester[var.alternate ? 1 : 0].id]
  user_data              = file("${path.module}/user-data.sh")
  root_block_device { volume_size = 25 }
  depends_on = [aws_vpc_security_group_ingress_rule.requester_host]
}
resource "aws_instance" "accepter" {
  provider               = aws.peer
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.accepter.id
  vpc_security_group_ids = [aws_security_group.accepter.id]
  user_data              = file("${path.module}/user-data.sh")
  root_block_device { volume_size = 25 }
  depends_on = [aws_vpc_security_group_ingress_rule.accepter_host]
}
output "guests" {
  value = [for guest in [aws_instance.requester, aws_instance.accepter] : {
    InstanceId       = guest.id
    PrivateIpAddress = guest.private_ip
    PublicIpAddress  = guest.public_ip
  }]
}
output "rules" { value = [aws_vpc_security_group_ingress_rule.peer.id, aws_vpc_security_group_egress_rule.peer[0].id, aws_vpc_security_group_egress_rule.peer[1].id] }
output "groups" { value = [aws_security_group.requester[0].id, aws_security_group.requester[1].id, aws_security_group.accepter.id] }
