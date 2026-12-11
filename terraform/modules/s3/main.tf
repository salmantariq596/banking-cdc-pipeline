# Lake buckets: Bronze, Silver, Gold, plus one for Airflow DAGs. Private, encrypted, versioned.

variable "name_prefix" {
  type        = string
  description = "Prefix for every bucket name, for example banking-cdc-dev."
}

variable "bronze_glacier_days" {
  type        = number
  default     = 30
  description = "Days before Bronze objects move to Glacier."
}

variable "tags" {
  type    = map(string)
  default = {}
}

locals {
  layers = toset(["bronze", "silver", "gold", "airflow"])
}

resource "aws_s3_bucket" "layer" {
  for_each = local.layers
  bucket   = "${var.name_prefix}-${each.key}"
  tags     = merge(var.tags, { layer = each.key })
}

resource "aws_s3_bucket_public_access_block" "layer" {
  for_each                = aws_s3_bucket.layer
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "layer" {
  for_each = aws_s3_bucket.layer
  bucket   = each.value.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "layer" {
  for_each = aws_s3_bucket.layer
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "bronze" {
  bucket = aws_s3_bucket.layer["bronze"].id
  rule {
    id     = "bronze-to-glacier"
    status = "Enabled"
    filter {}
    transition {
      days          = var.bronze_glacier_days
      storage_class = "GLACIER"
    }
    noncurrent_version_expiration {
      noncurrent_days = 90
    }
  }
}

output "bucket_arns" {
  value = { for layer, bucket in aws_s3_bucket.layer : layer => bucket.arn }
}

output "bucket_names" {
  value = { for layer, bucket in aws_s3_bucket.layer : layer => bucket.id }
}
