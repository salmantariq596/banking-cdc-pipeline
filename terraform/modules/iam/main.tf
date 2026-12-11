# Service roles with the least access each service needs. Bucket access is limited to the lake
# buckets passed in; nothing here uses wildcards for resources except where AWS requires it.

variable "name_prefix" {
  type = string
}

variable "lake_bucket_arns" {
  type        = map(string)
  description = "Bucket ARNs keyed by layer (bronze, silver, gold, airflow)."
}

variable "mwaa_secret_arns" {
  type        = list(string)
  description = "Secrets Manager secrets the MWAA role may read."
}

variable "debezium_secret_arns" {
  type        = list(string)
  description = "Secrets Manager secrets the Debezium role may read (its own only)."
}

variable "tags" {
  type    = map(string)
  default = {}
}

data "aws_iam_policy_document" "emr_service_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["elasticmapreduce.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "ec2_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "mwaa_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["airflow.amazonaws.com", "airflow-env.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "connect_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kafkaconnect.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "lake_rw" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [for arn in values(var.lake_bucket_arns) : "${arn}/*"]
  }
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = values(var.lake_bucket_arns)
  }
}

data "aws_iam_policy_document" "bronze_write" {
  statement {
    actions   = ["s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${var.lake_bucket_arns["bronze"]}/*"]
  }
}

data "aws_iam_policy_document" "mwaa_secrets" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = var.mwaa_secret_arns
  }
}

data "aws_iam_policy_document" "debezium_secrets" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = var.debezium_secret_arns
  }
}

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

# The custom EC2 role replaces EMR_EC2_DefaultRole, so the service role must be allowed to pass it.
data "aws_iam_policy_document" "emr_pass_role" {
  statement {
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.emr_ec2.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ec2.amazonaws.com"]
    }
  }
}

# EMR
resource "aws_iam_role" "emr_service" {
  name               = "${var.name_prefix}-emr-service"
  assume_role_policy = data.aws_iam_policy_document.emr_service_trust.json
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "emr_service" {
  role       = aws_iam_role.emr_service.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEMRServicePolicy_v2"
}

resource "aws_iam_role_policy" "emr_pass_role" {
  name   = "pass-ec2-role"
  role   = aws_iam_role.emr_service.id
  policy = data.aws_iam_policy_document.emr_pass_role.json
}

resource "aws_iam_role" "emr_ec2" {
  name               = "${var.name_prefix}-emr-ec2"
  assume_role_policy = data.aws_iam_policy_document.ec2_trust.json
  tags               = var.tags
}

resource "aws_iam_role_policy" "emr_ec2_lake" {
  name   = "lake-read-write"
  role   = aws_iam_role.emr_ec2.id
  policy = data.aws_iam_policy_document.lake_rw.json
}

resource "aws_iam_instance_profile" "emr_ec2" {
  name = "${var.name_prefix}-emr-ec2"
  role = aws_iam_role.emr_ec2.name
}

# MWAA
resource "aws_iam_role" "mwaa" {
  name               = "${var.name_prefix}-mwaa"
  assume_role_policy = data.aws_iam_policy_document.mwaa_trust.json
  tags               = var.tags
}

data "aws_iam_policy_document" "mwaa_runtime" {
  statement {
    actions   = ["s3:GetObject", "s3:GetObjectVersion", "s3:ListBucket", "s3:GetBucketPublicAccessBlock", "s3:GetAccountPublicAccessBlock"]
    resources = [var.lake_bucket_arns["airflow"], "${var.lake_bucket_arns["airflow"]}/*"]
  }
  statement {
    actions   = ["airflow:PublishMetrics"]
    resources = ["arn:aws:airflow:*:*:environment/${var.name_prefix}-*"]
  }
  statement {
    actions   = ["logs:CreateLogStream", "logs:CreateLogGroup", "logs:PutLogEvents", "logs:GetLogEvents", "logs:GetLogRecord", "logs:GetLogGroupFields", "logs:GetQueryResults"]
    resources = ["arn:aws:logs:*:*:log-group:airflow-${var.name_prefix}-*"]
  }
  statement {
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"] # PutMetricData does not support resource-level permissions
  }
  # Needed with the default AWS-owned key: access to the queues' encryption, only through SQS.
  statement {
    actions       = ["kms:Decrypt", "kms:DescribeKey", "kms:GenerateDataKey*", "kms:Encrypt"]
    not_resources = ["arn:aws:kms:*:${data.aws_caller_identity.current.account_id}:key/*"]
    condition {
      test     = "StringLike"
      variable = "kms:ViaService"
      values   = ["sqs.${data.aws_region.current.name}.amazonaws.com"]
    }
  }
  statement {
    actions   = ["sqs:ChangeMessageVisibility", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:GetQueueUrl", "sqs:ReceiveMessage", "sqs:SendMessage"]
    resources = ["arn:aws:sqs:*:*:airflow-celery-*"]
  }
}

resource "aws_iam_role_policy" "mwaa_runtime" {
  name   = "mwaa-runtime"
  role   = aws_iam_role.mwaa.id
  policy = data.aws_iam_policy_document.mwaa_runtime.json
}

resource "aws_iam_role_policy" "mwaa_secrets" {
  name   = "read-secrets"
  role   = aws_iam_role.mwaa.id
  policy = data.aws_iam_policy_document.mwaa_secrets.json
}

# Debezium runs as an MSK Connect connector, which replaces the Lambda role in the task text
# (ADR-0018): it needs to read its database secret and write nothing else.
resource "aws_iam_role" "debezium" {
  name               = "${var.name_prefix}-debezium-connect"
  assume_role_policy = data.aws_iam_policy_document.connect_trust.json
  tags               = var.tags
}

resource "aws_iam_role_policy" "debezium_secrets" {
  name   = "read-secrets"
  role   = aws_iam_role.debezium.id
  policy = data.aws_iam_policy_document.debezium_secrets.json
}

resource "aws_iam_role_policy" "debezium_bronze" {
  name   = "bronze-write"
  role   = aws_iam_role.debezium.id
  policy = data.aws_iam_policy_document.bronze_write.json
}

output "emr_service_role_arn" {
  value = aws_iam_role.emr_service.arn
}

output "emr_instance_profile_arn" {
  value = aws_iam_instance_profile.emr_ec2.arn
}

output "mwaa_role_arn" {
  value = aws_iam_role.mwaa.arn
}

output "debezium_role_arn" {
  value = aws_iam_role.debezium.arn
}
