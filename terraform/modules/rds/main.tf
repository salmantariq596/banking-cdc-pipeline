# SQL Server source database. The master password is created and rotated by RDS in Secrets
# Manager (manage_master_user_password); it never appears in Terraform variables or files.

variable "name_prefix" {
  type = string
}

variable "instance_class" {
  type = string
}

variable "allocated_storage_gb" {
  type = number
}

variable "multi_az" {
  type = bool
}

variable "backup_retention_days" {
  type    = number
  default = 7
}

variable "subnet_ids" {
  type        = list(string)
  description = "Private subnets in at least two availability zones."
}

variable "vpc_security_group_ids" {
  type = list(string)
}

variable "tags" {
  type    = map(string)
  default = {}
}

resource "aws_db_subnet_group" "this" {
  name       = "${var.name_prefix}-sqlserver"
  subnet_ids = var.subnet_ids
  tags       = var.tags
}

resource "aws_db_instance" "sqlserver" {
  identifier     = "${var.name_prefix}-sqlserver"
  engine         = "sqlserver-se" # CDC needs Standard or Enterprise edition
  engine_version = "16.00"
  license_model  = "license-included"
  instance_class = var.instance_class

  allocated_storage = var.allocated_storage_gb
  storage_type      = "gp3"
  storage_encrypted = true

  username                    = "bankingadmin"
  manage_master_user_password = true

  multi_az                = var.multi_az
  db_subnet_group_name    = aws_db_subnet_group.this.name
  vpc_security_group_ids  = var.vpc_security_group_ids
  publicly_accessible     = false
  backup_retention_period = var.backup_retention_days
  deletion_protection     = true
  skip_final_snapshot     = false

  final_snapshot_identifier = "${var.name_prefix}-sqlserver-final"
  tags                      = var.tags
}

output "endpoint" {
  value = aws_db_instance.sqlserver.address
}

output "master_secret_arn" {
  value = aws_db_instance.sqlserver.master_user_secret[0].secret_arn
}
