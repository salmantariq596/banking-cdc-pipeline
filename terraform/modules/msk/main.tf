# Managed Kafka. TLS in transit, IAM authentication, encrypted volumes.

variable "name_prefix" {
  type = string
}

variable "broker_instance_type" {
  type = string
}

variable "broker_count" {
  type        = number
  description = "A multiple of the number of subnets."
  validation {
    condition     = var.broker_count % length(var.subnet_ids) == 0
    error_message = "broker_count must be a multiple of the number of subnets."
  }
}

variable "volume_size_gb" {
  type = number
}

variable "kafka_version" {
  type    = string
  default = "3.8.x"
}

variable "subnet_ids" {
  type = list(string)
}

variable "security_group_ids" {
  type = list(string)
}

variable "tags" {
  type    = map(string)
  default = {}
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "${var.name_prefix}-kafka"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = var.broker_count

  broker_node_group_info {
    instance_type   = var.broker_instance_type
    client_subnets  = var.subnet_ids
    security_groups = var.security_group_ids
    storage_info {
      ebs_storage_info {
        volume_size = var.volume_size_gb
      }
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }

  tags = var.tags
}

output "bootstrap_brokers_iam" {
  value = aws_msk_cluster.this.bootstrap_brokers_sasl_iam
}

output "cluster_arn" {
  value = aws_msk_cluster.this.arn
}
