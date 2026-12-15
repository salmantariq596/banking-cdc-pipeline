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

# Task 8 access rules as IAM (MSK with IAM authentication has no separate Kafka ACLs): analysts
# read only the PII-masked copies, administrators read every topic. Attach the policies to the
# analyst and admin roles or groups of the organisation; none is created here.
locals {
  # arn:aws:kafka:<region>:<account>:cluster/<name>/<uuid> -> the topic and group ARN prefixes
  topic_prefix = replace(aws_msk_cluster.this.arn, ":cluster/", ":topic/")
  group_prefix = replace(aws_msk_cluster.this.arn, ":cluster/", ":group/")
}

data "aws_iam_policy_document" "masked_reader" {
  statement {
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [aws_msk_cluster.this.arn]
  }
  statement {
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = ["${local.topic_prefix}/banking.masked.*"]
  }
  statement {
    actions   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
    resources = ["${local.group_prefix}/analyst-*"]
  }
}

data "aws_iam_policy_document" "admin_reader" {
  statement {
    actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
    resources = [aws_msk_cluster.this.arn]
  }
  statement {
    actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
    resources = ["${local.topic_prefix}/*"]
  }
  statement {
    actions   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
    resources = ["${local.group_prefix}/admin-*"]
  }
}

resource "aws_iam_policy" "masked_reader" {
  name        = "${var.name_prefix}-kafka-masked-reader"
  description = "Read the PII-masked banking.masked.* topics only (consumer groups analyst-*)."
  policy      = data.aws_iam_policy_document.masked_reader.json
  tags        = var.tags
}

resource "aws_iam_policy" "admin_reader" {
  name        = "${var.name_prefix}-kafka-admin-reader"
  description = "Read every topic, unmasked CDC topics included (consumer groups admin-*)."
  policy      = data.aws_iam_policy_document.admin_reader.json
  tags        = var.tags
}

output "masked_reader_policy_arn" {
  value = aws_iam_policy.masked_reader.arn
}

output "admin_reader_policy_arn" {
  value = aws_iam_policy.admin_reader.arn
}
