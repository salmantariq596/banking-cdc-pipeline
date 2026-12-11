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
