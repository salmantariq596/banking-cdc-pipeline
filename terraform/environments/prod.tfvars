environment = "prod"

# Replace with your own network before planning. Placeholders only.
vpc_id             = "vpc-00000000000000000"
private_subnet_ids = ["subnet-00000000000000001", "subnet-00000000000000002", "subnet-00000000000000003"]

rds = {
  instance_class        = "db.r6i.xlarge"
  allocated_storage_gb  = 100
  multi_az              = true
  backup_retention_days = 35
}

msk = {
  instance_type  = "kafka.m5.large"
  broker_count   = 3
  volume_size_gb = 1000
}

emr = {
  master_instance_type = "m5.xlarge"
  core_instance_type   = "m5.2xlarge"
  min_core_nodes       = 2
  max_core_nodes       = 10
}

redshift = {
  enabled    = true
  node_type  = "dc2.large"
  node_count = 2
}

mwaa_environment_class = "mw1.medium"
bronze_glacier_days    = 30
