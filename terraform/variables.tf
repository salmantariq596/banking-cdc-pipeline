variable "region" {
  type    = string
  default = "me-central-1"
}

variable "environment" {
  type        = string
  description = "dev, staging or prod."
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod."
  }
}

variable "vpc_id" {
  type        = string
  description = "An existing VPC. Networking is not managed here."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Private subnets in at least two availability zones."
  validation {
    condition     = length(var.private_subnet_ids) >= 2
    error_message = "Give at least two private subnets."
  }
}

variable "rds" {
  type = object({
    instance_class        = string
    allocated_storage_gb  = number
    multi_az              = bool
    backup_retention_days = number
  })
}

variable "msk" {
  type = object({
    instance_type  = string
    broker_count   = number
    volume_size_gb = number
  })
}

variable "emr" {
  type = object({
    master_instance_type = string
    core_instance_type   = string
    min_core_nodes       = number
    max_core_nodes       = number
  })
}

variable "redshift" {
  type = object({
    enabled    = bool
    node_type  = string
    node_count = number
  })
}

variable "mwaa_environment_class" {
  type = string
}

variable "bronze_glacier_days" {
  type    = number
  default = 30
}
