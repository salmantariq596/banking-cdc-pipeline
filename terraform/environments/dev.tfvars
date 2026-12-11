environment = "dev"

# Replace with your own network before planning. Placeholders only.
vpc_id             = "vpc-00000000000000000"
private_subnet_ids = ["subnet-00000000000000001", "subnet-00000000000000002", "subnet-00000000000000003"]

rds = {
  instance_class        = "db.m5.large"
  allocated_storage_gb  = 100
  multi_az              = false
  backup_retention_days = 3
}

msk = {
  instance_type  = "kafka.t3.small"
  broker_count   = 3
  volume_size_gb = 100
}

emr = {
  master_instance_type = "m5.xlarge"
  core_instance_type   = "m5.xlarge"
  min_core_nodes       = 2
  max_core_nodes       = 4
}

redshift = {
  enabled    = false
  node_type  = "dc2.large"
  node_count = 2
}

mwaa_environment_class = "mw1.small"
bronze_glacier_days    = 30
