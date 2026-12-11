# Managed Airflow in private subnets. DAGs come from the airflow bucket.

variable "name_prefix" {
  type = string
}

variable "environment_class" {
  type = string
}

variable "dag_bucket_arn" {
  type = string
}

variable "execution_role_arn" {
  type = string
}

variable "subnet_ids" {
  type        = list(string)
  description = "Exactly two private subnets."
}

variable "security_group_ids" {
  type = list(string)
}

variable "tags" {
  type    = map(string)
  default = {}
}

resource "aws_mwaa_environment" "this" {
  name               = "${var.name_prefix}-airflow"
  airflow_version    = "2.10.3"
  environment_class  = var.environment_class
  source_bucket_arn  = var.dag_bucket_arn
  dag_s3_path        = "dags/"
  execution_role_arn = var.execution_role_arn

  network_configuration {
    security_group_ids = var.security_group_ids
    subnet_ids         = var.subnet_ids
  }

  webserver_access_mode = "PRIVATE_ONLY"

  logging_configuration {
    task_logs {
      enabled   = true
      log_level = "INFO"
    }
    scheduler_logs {
      enabled   = true
      log_level = "INFO"
    }
  }

  tags = var.tags
}

output "webserver_url" {
  value = aws_mwaa_environment.this.webserver_url
}
