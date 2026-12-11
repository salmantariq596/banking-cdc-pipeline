# Spark cluster with managed scaling between a minimum and a maximum number of core nodes.

variable "name_prefix" {
  type = string
}

variable "master_instance_type" {
  type = string
}

variable "core_instance_type" {
  type = string
}

variable "min_core_nodes" {
  type = number
}

variable "max_core_nodes" {
  type = number
}

variable "subnet_id" {
  type = string
}

variable "service_role_arn" {
  type = string
}

variable "instance_profile_arn" {
  type = string
}

variable "security_group_id" {
  type        = string
  description = "Added to every node so they can reach Kafka and SQL Server."
}

variable "log_bucket" {
  type        = string
  description = "Bucket name for cluster logs."
}

variable "tags" {
  type    = map(string)
  default = {}
}

resource "aws_emr_cluster" "spark" {
  name          = "${var.name_prefix}-spark"
  release_label = "emr-7.5.0"
  applications  = ["Spark"]

  service_role = var.service_role_arn
  log_uri      = "s3://${var.log_bucket}/emr-logs/"

  ec2_attributes {
    subnet_id        = var.subnet_id
    instance_profile = var.instance_profile_arn

    additional_master_security_groups = var.security_group_id
    additional_slave_security_groups  = var.security_group_id
  }

  master_instance_group {
    instance_type  = var.master_instance_type
    instance_count = 1
  }

  core_instance_group {
    instance_type  = var.core_instance_type
    instance_count = var.min_core_nodes
  }

  tags = var.tags
}

resource "aws_emr_managed_scaling_policy" "spark" {
  cluster_id = aws_emr_cluster.spark.id
  compute_limits {
    unit_type              = "Instances"
    minimum_capacity_units = var.min_core_nodes
    maximum_capacity_units = var.max_core_nodes
  }
}

output "cluster_id" {
  value = aws_emr_cluster.spark.id
}
