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
  vpc_id = aws_vpc.requester.id
  ingress {
    protocol    = "tcp"
    from_port   = 8080
    to_port     = 8080
    cidr_blocks = ["127.0.0.0/8"]
  }
  ingress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = [aws_vpc.accepter.cidr_block]
  }
  egress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "aws_security_group" "accepter" {
  provider = aws.peer
  vpc_id   = aws_vpc.accepter.id
  ingress {
    protocol    = "tcp"
    from_port   = 8080
    to_port     = 8080
    cidr_blocks = ["127.0.0.0/8"]
  }
  ingress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = [aws_vpc.requester.cidr_block]
  }
  egress {
    protocol    = "-1"
    from_port   = 0
    to_port     = 0
    cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "aws_instance" "requester" {
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.requester.id
  vpc_security_group_ids = [aws_security_group.requester.id]
  user_data              = file("${path.module}/user-data.sh")
  root_block_device { volume_size = 25 }
}
resource "aws_instance" "accepter" {
  provider               = aws.peer
  ami                    = "ami-00000000000000001"
  instance_type          = "t3.micro"
  subnet_id              = aws_subnet.accepter.id
  vpc_security_group_ids = [aws_security_group.accepter.id]
  user_data              = file("${path.module}/user-data.sh")
  root_block_device { volume_size = 25 }
}
output "guests" {
  value = [for guest in [aws_instance.requester, aws_instance.accepter] : {
    InstanceId       = guest.id
    PrivateIpAddress = guest.private_ip
    PublicIpAddress  = guest.public_ip
    PublicDnsName    = guest.public_dns
    PrivateDnsName   = guest.private_dns
  }]
}
