resource "aws_iam_role" "proxy" {
  name = "local-database-proxy"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "rds.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy" "proxy" {
  role = aws_iam_role.proxy.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = aws_secretsmanager_secret.database.arn }]
  })
}
resource "aws_db_proxy" "database" {
  name                   = "native-cluster-proxy"
  engine_family          = "POSTGRESQL"
  require_tls            = true
  idle_client_timeout    = 1800
  role_arn               = aws_iam_role.proxy.arn
  vpc_subnet_ids         = aws_subnet.database[*].id
  vpc_security_group_ids = [aws_security_group.database[0].id]
  auth {
    auth_scheme               = "SECRETS"
    client_password_auth_type = "POSTGRES_SCRAM_SHA_256"
    iam_auth                  = "DISABLED"
    secret_arn                = aws_secretsmanager_secret.database.arn
  }
  depends_on = [aws_iam_role_policy.proxy, aws_secretsmanager_secret_version.database]
}
variable "init_query" { default = "SET statement_timeout = '7s'" }
resource "aws_db_proxy_default_target_group" "database" {
  db_proxy_name = aws_db_proxy.database.name
  connection_pool_config {
    max_connections_percent      = 80
    max_idle_connections_percent = 50
    connection_borrow_timeout    = 120
    init_query                   = var.init_query
  }
}
resource "aws_db_proxy_target" "database" {
  db_cluster_identifier = aws_rds_cluster.database.cluster_identifier
  db_proxy_name         = aws_db_proxy.database.name
  target_group_name     = aws_db_proxy_default_target_group.database.name
  depends_on            = [aws_rds_cluster_instance.member]
}
resource "aws_db_proxy_endpoint" "reader" {
  db_proxy_name          = aws_db_proxy.database.name
  db_proxy_endpoint_name = "native-cluster-reader"
  vpc_subnet_ids         = aws_subnet.database[*].id
  target_role            = "READ_ONLY"
}
