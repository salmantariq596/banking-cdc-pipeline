# Plan-only reference deployment (ADR-0018). Nothing here is applied by CI or by default.

locals {
  name_prefix = "banking-cdc-${var.environment}"
  tags = {
    project     = "banking-cdc-pipeline"
    environment = var.environment
    managed_by  = "terraform"
  }
}

data "aws_caller_identity" "current" {}

# One security group for the data services. The services are reached only from inside it.
resource "aws_security_group" "data" {
  name        = "${local.name_prefix}-data"
  description = "Banking CDC data services"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "self" {
  security_group_id            = aws_security_group.data.id
  referenced_security_group_id = aws_security_group.data.id
  ip_protocol                  = "-1"
  description                  = "Traffic between the data services"
}

resource "aws_vpc_security_group_egress_rule" "self" {
  security_group_id            = aws_security_group.data.id
  referenced_security_group_id = aws_security_group.data.id
  ip_protocol                  = "-1"
  description                  = "Traffic between the data services"
}

resource "aws_vpc_security_group_egress_rule" "https" {
  security_group_id = aws_security_group.data.id
  cidr_ipv4         = "0.0.0.0/0"
  from_port         = 443
  to_port           = 443
  ip_protocol       = "tcp"
  description       = "AWS APIs"
}

# Password for the Debezium database user. RDS and Redshift manage their own admin secrets.
resource "random_password" "debezium" {
  length  = 32
  special = false
}

resource "aws_secretsmanager_secret" "debezium_db" {
  name                    = "${local.name_prefix}/debezium-db-user"
  recovery_window_in_days = var.environment == "prod" ? 30 : 7
}

resource "aws_secretsmanager_secret_version" "debezium_db" {
  secret_id     = aws_secretsmanager_secret.debezium_db.id
  secret_string = jsonencode({ username = "debezium", password = random_password.debezium.result })
}

module "s3" {
  tags                = local.tags
  source              = "./modules/s3"
  name_prefix         = "${local.name_prefix}-${data.aws_caller_identity.current.account_id}"
  bronze_glacier_days = var.bronze_glacier_days
}

module "rds" {
  tags                   = local.tags
  source                 = "./modules/rds"
  name_prefix            = local.name_prefix
  instance_class         = var.rds.instance_class
  allocated_storage_gb   = var.rds.allocated_storage_gb
  multi_az               = var.rds.multi_az
  backup_retention_days  = var.rds.backup_retention_days
  subnet_ids             = var.private_subnet_ids
  vpc_security_group_ids = [aws_security_group.data.id]
}

module "msk" {
  tags                 = local.tags
  source               = "./modules/msk"
  name_prefix          = local.name_prefix
  broker_instance_type = var.msk.instance_type
  broker_count         = var.msk.broker_count
  volume_size_gb       = var.msk.volume_size_gb
  subnet_ids           = slice(var.private_subnet_ids, 0, min(3, length(var.private_subnet_ids)))
  security_group_ids   = [aws_security_group.data.id]
}

module "iam" {
  tags             = local.tags
  source           = "./modules/iam"
  name_prefix      = local.name_prefix
  lake_bucket_arns = module.s3.bucket_arns
  # Fixed-length lists, so planning knows their size before the ARNs exist.
  mwaa_secret_arns     = [aws_secretsmanager_secret.debezium_db.arn, module.rds.master_secret_arn]
  debezium_secret_arns = [aws_secretsmanager_secret.debezium_db.arn]
}

module "emr" {
  tags                 = local.tags
  source               = "./modules/emr"
  name_prefix          = local.name_prefix
  master_instance_type = var.emr.master_instance_type
  core_instance_type   = var.emr.core_instance_type
  min_core_nodes       = var.emr.min_core_nodes
  max_core_nodes       = var.emr.max_core_nodes
  subnet_id            = var.private_subnet_ids[0]
  service_role_arn     = module.iam.emr_service_role_arn
  security_group_id    = aws_security_group.data.id
  instance_profile_arn = module.iam.emr_instance_profile_arn
  log_bucket           = module.s3.bucket_names["airflow"]
}

module "redshift" {
  tags                   = local.tags
  count                  = var.redshift.enabled ? 1 : 0
  source                 = "./modules/redshift"
  name_prefix            = local.name_prefix
  node_type              = var.redshift.node_type
  node_count             = var.redshift.node_count
  subnet_ids             = var.private_subnet_ids
  vpc_security_group_ids = [aws_security_group.data.id]
}

module "mwaa" {
  tags               = local.tags
  source             = "./modules/mwaa"
  name_prefix        = local.name_prefix
  environment_class  = var.mwaa_environment_class
  dag_bucket_arn     = module.s3.bucket_arns["airflow"]
  execution_role_arn = module.iam.mwaa_role_arn
  subnet_ids         = slice(var.private_subnet_ids, 0, 2)
  security_group_ids = [aws_security_group.data.id]
}
