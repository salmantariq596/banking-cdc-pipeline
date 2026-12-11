# Optional warehouse that replaces PostgreSQL in the cloud. The admin password is managed in
# Secrets Manager by Redshift itself.

variable "name_prefix" {
  type = string
}

variable "node_type" {
  type = string
}

variable "node_count" {
  type = number
}

variable "subnet_ids" {
  type = list(string)
}

variable "vpc_security_group_ids" {
  type = list(string)
}

variable "tags" {
  type    = map(string)
  default = {}
}

resource "aws_redshift_subnet_group" "this" {
  name       = "${var.name_prefix}-warehouse"
  subnet_ids = var.subnet_ids
  tags       = var.tags
}

resource "aws_redshift_cluster" "warehouse" {
  cluster_identifier = "${var.name_prefix}-warehouse"
  database_name      = "banking_dw"
  node_type          = var.node_type
  number_of_nodes    = var.node_count

  master_username        = "warehouse_admin"
  manage_master_password = true

  cluster_subnet_group_name = aws_redshift_subnet_group.this.name
  vpc_security_group_ids    = var.vpc_security_group_ids
  publicly_accessible       = false
  encrypted                 = true

  final_snapshot_identifier = "${var.name_prefix}-warehouse-final"
  tags                      = var.tags
}

output "endpoint" {
  value = aws_redshift_cluster.warehouse.endpoint
}

output "master_secret_arn" {
  value = aws_redshift_cluster.warehouse.master_password_secret_arn
}
