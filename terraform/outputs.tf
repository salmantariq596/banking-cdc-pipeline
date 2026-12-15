output "kafka_bootstrap_brokers" {
  value = module.msk.bootstrap_brokers_iam
}

output "sqlserver_endpoint" {
  value = module.rds.endpoint
}

output "lake_buckets" {
  value = module.s3.bucket_names
}

output "airflow_url" {
  value = module.mwaa.webserver_url
}

output "kafka_masked_reader_policy_arn" {
  description = "Attach to analyst roles: masked topics only (Task 8)."
  value       = module.msk.masked_reader_policy_arn
}

output "kafka_admin_reader_policy_arn" {
  description = "Attach to administrator roles: every topic."
  value       = module.msk.admin_reader_policy_arn
}
